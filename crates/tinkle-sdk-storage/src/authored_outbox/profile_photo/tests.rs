use super::*;

const OWNER: &str = "user:42";
const ID: &str = "abcdef01-2345-4678-9012-abcdef012345";

// Payload, receipt and evidence are distinct opaque SDK values here.
fn photo(state: S) -> OutgoingJob {
    OutgoingJob {
        job_id: ID.into(),
        source: "a".repeat(64),
        target_key: format!("target:{OWNER}"),
        method: SET_PROFILE_PHOTO.into(),
        payload: vec![1],
        state,
        response: match state {
            S::ActionPending | S::ActionProcessing => vec![2],
            _ => vec![],
        },
        last_outcome: None,
        revision: if state == S::ActionPrepared { 0 } else { 1 },
        cache_generation: 0,
        cache_incarnation: 0,
    }
}

fn adopt(
    db: &Storage,
    job: &OutgoingJob,
    database: &str,
    evidence: Option<&[u8]>,
) -> Result<OutgoingJob, StorageError> {
    db.adopt_profile_photo(
        OWNER,
        job,
        database,
        evidence,
        |_| false,
        |_, _| true,
        || true,
    )
}

fn assert_retired(db: &Storage, database: &str) {
    let job = photo(S::ActionPrepared);
    assert_eq!(db.outgoing(OWNER, &job.source, ID).unwrap(), None);
    assert!(matches!(
        db.insert_outgoing(OWNER, &job),
        Err(IntentConflict)
    ));
    assert!(matches!(
        adopt(db, &photo(S::ActionUnconfirmed), database, None),
        Err(IntentConflict)
    ));
}

#[test]
fn channel_photo_upgrade_reserves_old_keys_before_discard_and_never_picks_a_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("channels.sqlite");
    let path = path.to_str().unwrap();
    let open = || Storage::open(path).unwrap();
    let mut payload = vec![8, 7, 18, 2, 8, 9, 26, 36];
    payload.extend_from_slice(ID.as_bytes());
    let job = OutgoingJob {
        method: EDIT_PHOTO.into(),
        target_key: "target:room:7".into(),
        payload: payload.clone(),
        ..photo(S::ActionPrepared)
    };
    drop(open());
    let sql = Connection::open(path).unwrap();
    sql.execute(
        "DELETE FROM meta WHERE key='channel_photo_reservations'",
        [],
    )
    .unwrap();
    // Old preparations could repeat the same scalar; reserve their key, never
    // use protobuf merging to turn them into new dispatch authority.
    let legacy = [payload.as_slice(), &[8, 7]].concat();
    for (p, id, bytes) in [
        (OWNER, "old", &legacy),
        ("user:7", "a", &payload),
        ("user:7", "b", &payload),
    ] {
        sql.execute(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
            VALUES(?1,?2,?3,'target:room:7',?4,?5,?6)",
            params![
                p,
                job.source,
                id,
                EDIT_PHOTO,
                bytes,
                S::ActionPrepared as i64
            ],
        )
        .unwrap();
    }
    sql.execute_batch(
        "CREATE TRIGGER fail_reservation BEFORE INSERT ON outgoing_authored_dismissed
        BEGIN SELECT RAISE(ABORT,'reservation failed'); END;",
    )
    .unwrap();
    assert!(Storage::open(path).is_err());
    assert_eq!(
        sql.query_row(
            "SELECT count(*) FROM meta WHERE key='channel_photo_reservations'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    sql.execute_batch("DROP TRIGGER fail_reservation").unwrap();
    drop(sql);
    let db = open();
    assert_eq!(
        db.outgoing(OWNER, &job.source, "old")
            .unwrap()
            .unwrap()
            .payload,
        legacy
    );
    assert!(db.discard_outgoing(OWNER, &job.source, "old").unwrap());
    assert!(db.discard_outgoing("user:7", &job.source, "b").unwrap());
    drop(db);
    let db = open();
    assert!(matches!(
        db.insert_outgoing(OWNER, &job),
        Err(IntentConflict)
    ));
    let survivor = db.outgoing("user:7", &job.source, "a").unwrap().unwrap();
    assert!(matches!(
        db.check_photo_claim("user:7", &survivor, |_| false),
        Err(IntentConflict)
    ));
    db.insert_outgoing("user:8", &job).unwrap();
    assert!(db
        .check_photo_claim("user:8", &job, |_| false)
        .unwrap()
        .is_none());
}

#[test]
fn direct_and_durable_chat_photo_claims_serialize_across_handles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("photos.sqlite");
    let path = path.to_str().unwrap();
    let left = Storage::open(path).unwrap();
    let right = Storage::open(path).unwrap();
    let job = OutgoingJob {
        method: EDIT_CHAT_PHOTO.into(),
        target_key: "target:room:7".into(),
        ..photo(S::ActionPrepared)
    };
    let gate = std::sync::Barrier::new(2);
    let (direct, retained) = std::thread::scope(|threads| {
        let direct = threads.spawn(|| {
            gate.wait();
            left.reserve_direct_chat_photo(OWNER, &job.source, 0, 71, &[1; 32], |_| true)
        });
        gate.wait();
        let retained = right.prepare_chat_photo(OWNER, &job, 71, |_| true);
        (direct.join().unwrap(), retained)
    });
    match (direct, retained) {
        (Ok(()), Err(IntentConflict)) => {
            assert!(right.list_outgoing(OWNER, &job.source).unwrap().is_empty())
        }
        (Err(IntentConflict), Ok(winner)) => {
            assert_eq!(winner, job);
            assert!(right.discard_outgoing(OWNER, &job.source, ID).unwrap());
        }
        _ => panic!("expected one numeric key owner"),
    }
    drop((left, right));
    let db = Storage::open(path).unwrap();
    assert!(matches!(
        db.prepare_chat_photo(OWNER, &job, 71, |_| false),
        Err(IntentConflict)
    ));
    db.clear_principal(OWNER).unwrap();
    assert!(matches!(
        db.reserve_direct_chat_photo(OWNER, &job.source, 0, 71, &[1; 32], |_| true),
        Err(CacheScopeChanged)
    ));
    let fresh = OutgoingJob {
        cache_incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
        cache_generation: db
            .capture_message_scope(OWNER, &job.target_key)
            .unwrap()
            .generation(),
        ..job
    };
    assert_eq!(
        db.prepare_chat_photo(OWNER, &fresh, 71, |_| false).unwrap(),
        fresh
    );
}

#[test]
fn protected_photo_slot_has_one_winner_across_independent_handles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let first = Storage::open(path).unwrap();
    let database = first.authored_cache_identity().unwrap();
    let second = Storage::open_existing(path, &database).unwrap();
    let left = photo(S::ActionPrepared);
    let mut right = left.clone();
    right.job_id = "12345678-1234-4234-8234-123456789012".into();
    right.payload = vec![2];
    let claim = |db: &Storage, job: &OutgoingJob| {
        db.prepare_protected_profile_photo(OWNER, job, &database, |_| false)
    };
    assert!(matches!(
        first.prepare_protected_profile_photo(OWNER, &left, "other", |_| false),
        Err(CacheScopeChanged)
    ));
    let gate = std::sync::Barrier::new(2);
    let (a, b) = std::thread::scope(|threads| {
        let task = threads.spawn(|| {
            gate.wait();
            claim(&first, &left)
        });
        gate.wait();
        let other = claim(&second, &right);
        (task.join().unwrap(), other)
    });
    let (winner, loser) = match (a, b) {
        (Ok(job), Err(IntentConflict)) if job == left => (left, right),
        (Err(IntentConflict), Ok(job)) if job == right => (right, left),
        _ => panic!("expected exactly one protected slot"),
    };
    drop((first, second));
    let db = Storage::open_existing(path, &database).unwrap();
    assert_eq!(db.list_outgoing(OWNER, &winner.source).unwrap().len(), 1);
    assert!(matches!(claim(&db, &winner), Err(IntentConflict)));
    assert!(matches!(claim(&db, &loser), Err(IntentConflict)));
    assert!(db
        .discard_prepared_profile_photo(OWNER, &winner, || true)
        .is_ok());
    assert_eq!(claim(&db, &loser).unwrap(), loser);
}

#[test]
fn profile_preparation_serializes_uuid_claims_across_handles_and_reopen() {
    use std::sync::Barrier;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let first = Storage::open(path).unwrap();
    let database = first.authored_cache_identity().unwrap();
    let second = Storage::open_existing(path, &database).unwrap();
    // The SDK supplies the selector comparison; use the first byte as the key here.
    let left = photo(S::ActionPrepared);
    let mut right = left.clone();
    right.job_id = "other".into();
    right.payload.push(2);
    let claim = |db: &Storage, job: &OutgoingJob| {
        db.prepare_profile_photo(OWNER, job, |bytes| bytes.first() == job.payload.first())
    };
    let gate = Barrier::new(2);
    let (a, b) = std::thread::scope(|threads| {
        let task = threads.spawn(|| {
            gate.wait();
            claim(&first, &left)
        });
        gate.wait();
        let other = claim(&second, &right);
        (task.join().unwrap(), other)
    });
    let (winner, loser) = match (a, b) {
        (Ok(job), Err(IntentConflict)) if job == left => (left, right),
        (Err(IntentConflict), Ok(job)) if job == right => (right, left),
        _ => panic!("expected one exact preparation and one UUID conflict"),
    };
    drop((first, second));
    let db = Storage::open_existing(path, &database).unwrap();
    assert_eq!(claim(&db, &winner).unwrap(), winner);
    assert!(matches!(claim(&db, &loser), Err(IntentConflict)));
    let mut changed = winner.clone();
    changed.payload.push(3);
    assert!(matches!(claim(&db, &changed), Err(IntentConflict)));
    assert_eq!(db.list_outgoing(OWNER, &winner.source).unwrap().len(), 1);
    assert_eq!(claim(&db, &winner).unwrap(), winner);

    let mut other = loser;
    other.source = "b".repeat(64);
    assert_eq!(claim(&db, &other).unwrap(), other);
    other.source = winner.source;
    other.target_key = "target:user:7".into();
    assert_eq!(
        db.prepare_profile_photo("user:7", &other, |_| true)
            .unwrap(),
        other
    );
}

#[test]
fn profile_settlement_checks_competitors_inside_the_writer_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let other = Storage::open_existing(path, &database).unwrap();
    other
        .lock()
        .unwrap()
        .execute_batch("PRAGMA busy_timeout=0")
        .unwrap();
    let job = photo(S::ActionPending);
    adopt(&db, &job, &database, Some(&[3])).unwrap();
    let mut rival = photo(S::ActionPrepared);
    rival.job_id = "another".into();
    other.insert_outgoing(OWNER, &rival).unwrap();
    for next in [None, Some((S::ActionCanceled, &[4_u8][..], &[5_u8][..]))] {
        let result = db.settle_profile_photo_action(
            OWNER,
            &job,
            Some(&[3]),
            next,
            |payload| {
                assert_eq!(payload, rival.payload);
                let deletion = other.discard_outgoing(OWNER, &rival.source, &rival.job_id);
                assert!(
                    matches!(deletion, Err(StorageError::Unavailable(e)) if e.contains("locked"))
                );
                true
            },
            || unreachable!("conflicting claim reached commit"),
        );
        assert!(matches!(result, Err(IntentConflict)));
    }
    drop((db, other));
    let db = Storage::open_existing(path, &database).unwrap();
    assert_eq!(
        db.profile_photo_snapshot(OWNER, &job.source, ID).unwrap(),
        Some((job, Some(vec![3])))
    );
    assert_eq!(
        db.outgoing(OWNER, &rival.source, &rival.job_id).unwrap(),
        Some(rival)
    );
}

#[test]
fn pending_import_rolls_back_together_and_reopens_without_replacing_newer_evidence() {
    for state in [S::ActionPending, S::ActionProcessing] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("profile.sqlite");
        let path = path.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let database = db.authored_cache_identity().unwrap();
        let job = photo(state);
        assert!(matches!(
            db.adopt_profile_photo(
                OWNER,
                &job,
                &database,
                Some(&[3]),
                |_| false,
                |_, _| unreachable!(),
                || false,
            ),
            Err(CacheScopeChanged)
        ));
        assert_eq!(db.outgoing(OWNER, &job.source, ID).unwrap(), None);
        assert_eq!(
            db.outgoing_action_evidence(OWNER, &job.source, ID).unwrap(),
            None
        );
        assert_eq!(adopt(&db, &job, &database, Some(&[3])).unwrap(), job);
        drop(db);

        let db = Storage::open_existing(path, &database).unwrap();
        assert_eq!(db.outgoing(OWNER, &job.source, ID).unwrap().unwrap(), job);
        db.settle_profile_photo_action(
            OWNER,
            &job,
            Some(&[3]),
            Some((S::ActionSucceeded, &[4], &[5])),
            |_| unreachable!(),
            || true,
        )
        .unwrap();
        let advanced = db.outgoing(OWNER, &job.source, ID).unwrap().unwrap();
        let resume = |accept| {
            db.adopt_profile_photo(
                OWNER,
                &job,
                &database,
                Some(&[3]),
                |_| unreachable!(),
                |retained, prior| {
                    assert_eq!(retained, &advanced);
                    assert_eq!(prior, Some([5].as_slice()));
                    accept
                },
                || true,
            )
        };
        assert!(matches!(resume(false), Err(IntentConflict)));
        assert_eq!(resume(true).unwrap(), advanced);
        assert_eq!(
            db.outgoing(OWNER, &job.source, ID).unwrap().unwrap(),
            advanced
        );
        assert_eq!(
            db.outgoing_action_evidence(OWNER, &job.source, ID).unwrap(),
            Some(vec![5])
        );
        assert!(db.discard_outgoing(OWNER, &job.source, ID).unwrap());
        drop(db);
        assert_retired(&Storage::open_existing(path, &database).unwrap(), &database);
    }
}

#[test]
fn adoption_requires_original_disk_database_and_live_incarnation() {
    let job = photo(S::ActionUnconfirmed);
    let memory = Storage::open_in_memory().unwrap();
    let identity = memory.authored_cache_identity().unwrap();
    assert!(matches!(
        adopt(&memory, &job, &identity, None),
        Err(StorageError::Unavailable(_))
    ));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let database = db.authored_cache_identity().unwrap();
    drop(db);
    std::fs::rename(&path, dir.path().join("saved")).unwrap();
    let replacement = Storage::open(path.to_str().unwrap()).unwrap();
    assert!(matches!(
        adopt(&replacement, &job, &database, None),
        Err(CacheScopeChanged)
    ));
    let database = replacement.authored_cache_identity().unwrap();
    assert_eq!(adopt(&replacement, &job, &database, None).unwrap(), job);
    assert_eq!(
        replacement
            .outgoing_action_evidence(OWNER, &job.source, ID)
            .unwrap(),
        None
    );
    replacement.clear_principal(OWNER).unwrap();
    assert!(matches!(
        adopt(&replacement, &job, &database, None),
        Err(CacheScopeChanged)
    ));
}

#[test]
fn existing_profile_must_match_and_pass_compatibility_under_the_writer_lock() {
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
    let database = db.authored_cache_identity().unwrap();
    let prepared = photo(S::ActionPrepared);
    db.insert_outgoing(OWNER, &prepared).unwrap();
    let job = photo(S::ActionUnconfirmed);
    assert!(matches!(
        adopt(&db, &job, &database, None),
        Err(IntentConflict)
    ));
    assert!(!tombstone(&db.lock().unwrap(), OWNER, &job.source, ID).unwrap());
    assert!(db
        .transition_outgoing_action(OWNER, &prepared, S::ActionDispatching, &[], None)
        .unwrap());
    let dispatching = db.outgoing(OWNER, &job.source, ID).unwrap().unwrap();
    let mut changed = job.clone();
    changed.payload.push(9);
    assert!(matches!(
        adopt(&db, &changed, &database, None),
        Err(IntentConflict)
    ));
    let resume = |current| {
        db.adopt_profile_photo(
            OWNER,
            &job,
            &database,
            None,
            |_| false,
            |live, prior| {
                assert_eq!(prior, None);
                let rival =
                    other.transition_outgoing_action(OWNER, live, S::ActionFailed, &[9], None);
                assert!(matches!(rival, Err(StorageError::Unavailable(e)) if e.contains("locked")));
                true
            },
            || current,
        )
    };
    assert!(matches!(resume(false), Err(CacheScopeChanged)));
    assert!(!tombstone(&db.lock().unwrap(), OWNER, &job.source, ID).unwrap());
    assert_eq!(resume(true).unwrap(), dispatching);
    assert!(db
        .transition_outgoing_action(OWNER, &dispatching, S::ActionFailed, &[4], None)
        .unwrap());
    assert!(db.discard_outgoing(OWNER, &job.source, ID).unwrap());
    assert_retired(&db, &database);
}

#[test]
fn invalid_candidate_or_evidence_does_not_claim_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let uncertain = photo(S::ActionUnconfirmed);
    let mut invalid = uncertain.clone();
    invalid.job_id = ID.to_ascii_uppercase();
    let pending = photo(S::ActionPending);
    for result in [
        adopt(&db, &invalid, &database, None),
        adopt(&db, &photo(S::ActionPrepared), &database, None),
        adopt(&db, &pending, &database, None),
        adopt(&db, &pending, &database, Some(&[])),
        adopt(&db, &pending, &database, Some(&[0; 16385])),
        adopt(&db, &uncertain, &database, Some(&[3])),
    ] {
        assert!(matches!(result, Err(IntentConflict)));
    }
    assert_eq!(adopt(&db, &uncertain, &database, None).unwrap(), uncertain);
}

#[test]
fn other_owners_lanes_and_import_receipts_cannot_supply_profile_identity() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let job = photo(S::ActionUnconfirmed);
    let prepared = photo(S::ActionPrepared);
    let rejected = || {
        assert!(matches!(
            adopt(&db, &job, &database, None),
            Err(IntentConflict)
        ));
    };
    db.insert_outgoing("user:7", &prepared).unwrap();
    rejected();
    assert!(db.discard_outgoing("user:7", &job.source, ID).unwrap());
    db.insert_attachment(OWNER, &prepared, "claimed").unwrap();
    rejected();
    assert!(matches!(
        db.discard_prepared_profile_photo(OWNER, &prepared, || true),
        Err(IntentConflict)
    ));
    let conn = db.lock().unwrap();
    conn.execute("DELETE FROM outgoing_jobs", []).unwrap();
    conn.execute(
        "INSERT INTO outgoing_attachment_imports VALUES(?1,?2,?3,'target:room:7','lane',X'01',NULL)",
        params![OWNER, job.source, ID.to_ascii_uppercase()],
    )
    .unwrap();
    drop(conn);
    rejected();
    let conn = db.lock().unwrap();
    conn.execute("DELETE FROM outgoing_attachment_imports", [])
        .unwrap();
    drop(conn);
    // A live job plus a tombstone normally allows re-adoption, but not if the
    // reservation is already backing a different import.
    assert_eq!(adopt(&db, &job, &database, None).unwrap(), job);
    let conn = db.lock().unwrap();
    conn.execute(
        "INSERT INTO outgoing_authored_imports VALUES(?1,?2,?3,'op',7,'unconfirmed','slot')",
        params![OWNER, job.source, ID],
    )
    .unwrap();
    drop(conn);
    rejected();
}

#[test]
fn competing_profile_uuid_and_full_principal_inventory_block_import() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let job = photo(S::ActionUnconfirmed);
    let mut other = photo(S::ActionPrepared);
    other.job_id = "other".into();
    other.payload = vec![7];
    db.insert_outgoing(OWNER, &other).unwrap();
    let conflict = || {
        db.adopt_profile_photo(
            OWNER,
            &job,
            &database,
            None,
            |bytes| bytes == [7],
            |_, _| true,
            || true,
        )
    };
    assert!(matches!(conflict(), Err(IntentConflict)));
    db.lock()
        .unwrap()
        .execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<255)
             INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
             SELECT ?1,?2,i,?3,?4,X'01',?5 FROM n",
            params![
                OWNER,
                "b".repeat(64),
                job.target_key,
                job.method,
                S::ActionPrepared as i64
            ],
        )
        .unwrap();
    assert!(matches!(
        adopt(&db, &job, &database, None),
        Err(IntentConflict)
    ));
    assert!(db.discard_outgoing(OWNER, &"b".repeat(64), "1").unwrap());
    assert_eq!(adopt(&db, &job, &database, None).unwrap(), job);
    assert!(matches!(conflict(), Err(IntentConflict)));
    assert_eq!(adopt(&db, &job, &database, None).unwrap(), job);
}

#[test]
fn prepared_discard_compares_replacement_and_rolls_back_before_retiring_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let database = db.authored_cache_identity().unwrap();
    let job = photo(S::ActionPrepared);
    db.insert_outgoing(OWNER, &job).unwrap();
    assert!(matches!(
        db.discard_prepared_profile_photo(OWNER, &job, || false),
        Err(CacheScopeChanged)
    ));
    assert_eq!(db.outgoing(OWNER, &job.source, ID).unwrap().unwrap(), job);
    assert!(db.discard_outgoing(OWNER, &job.source, ID).unwrap());
    let mut replacement = job.clone();
    replacement.payload.push(7);
    db.insert_outgoing(OWNER, &replacement).unwrap();
    assert!(matches!(
        db.discard_prepared_profile_photo(OWNER, &job, || true),
        Err(IntentConflict)
    ));
    db.discard_prepared_profile_photo(OWNER, &replacement, || true)
        .unwrap();
    assert!(!db
        .transition_outgoing_action(OWNER, &replacement, S::ActionDispatching, &[], None)
        .unwrap());
    drop(db);
    assert_retired(&Storage::open_existing(path, &database).unwrap(), &database);
}

#[test]
fn private_evidence_or_dispatch_prevents_prepared_discard() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    let job = photo(S::ActionPrepared);
    db.insert_outgoing(OWNER, &job).unwrap();
    db.lock()
        .unwrap()
        .execute(
            "INSERT INTO outgoing_action_evidence_v1 VALUES(?1,?2,?3,X'01')",
            params![OWNER, job.source, ID],
        )
        .unwrap();
    assert!(matches!(
        db.discard_prepared_profile_photo(OWNER, &job, || true),
        Err(IntentConflict)
    ));
    assert_eq!(
        db.outgoing_action_evidence(OWNER, &job.source, ID).unwrap(),
        Some(vec![1])
    );
    db.lock()
        .unwrap()
        .execute("DELETE FROM outgoing_action_evidence_v1", [])
        .unwrap();
    assert!(db
        .transition_outgoing_action(OWNER, &job, S::ActionDispatching, &[], None)
        .unwrap());
    assert!(matches!(
        db.discard_prepared_profile_photo(OWNER, &job, || true),
        Err(IntentConflict)
    ));
    assert_eq!(
        db.outgoing(OWNER, &job.source, ID).unwrap().unwrap().state,
        S::ActionDispatching
    );
}
