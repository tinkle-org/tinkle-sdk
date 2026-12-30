use super::*;
use tinkle_sdk_storage::preferences::{Snapshot, Value};

fn seed_gallery(db: &Storage, key: &str, revision: u64) -> Snapshot {
    db.commit_preferences(
        &db.preference_snapshot(USER, key).unwrap(),
        "fixture",
        &[Value {
            slot: 11,
            payload: wire::joined([
                wire::scalar(1, revision),
                wire::scalar(2, 41),
                wire::scalar(3, 41),
            ]),
            gallery_revision: Some(revision),
        }],
    )
    .unwrap();
    db.preference_snapshot(USER, key).unwrap()
}

async fn submit_pending(sending: &Sending<'_>, calls: &mut Requests) -> OutgoingJob {
    let bytes = recorded();
    sending
        .enqueue_action_raw(JOB.into(), SET.into(), bytes.clone())
        .await
        .unwrap();
    let job = exchange(
        calls,
        sending.resume(JOB.into(), SendRetry::Never, None),
        SET,
        &bytes,
        Outcome::Payload(p::SetProfilePhotoRequest::receipt(status(1, 1))),
    )
    .await
    .unwrap();
    assert_eq!(job.state, OutgoingState::ActionPending);
    assert_eq!(job.payload, bytes);
    job
}

fn accepted() -> p::ProfilePhotoUpdate {
    p::ProfilePhotoUpdate {
        reference_withheld: Some(true),
        gallery_revision: 8,
        ..terminal(3, 2)
    }
}

#[derive(Clone, Copy, Debug)]
enum Interrupt {
    Drop,
    Deadline,
    ReplaceBeforeWithdrawal,
    LoseWriteRace,
}

async fn interrupted_lookup(interrupt: Interrupt) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lookup.sqlite");
    let path = path.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let budget = Duration::from_secs(4);
    let (client, host, mut calls) =
        connect_fixture(db, |cfg| cfg.connection.max_rpc_timeout = budget, true).await;
    let db = client.sqlite_storage().unwrap();
    let generation = client.session_generation().unwrap();
    let profile = generation.profile.get().unwrap();
    let key = profile.account_digest();
    let before = seed_gallery(&db, &key, 7);
    let sending = client.sending();
    let job = submit_pending(&sending, &mut calls).await;
    let mut attempt = Box::pin(sending.get_profile_photo_update(JOB.into(), None));
    let (call, reply) = tokio::select! {
        call = calls.recv() => call.unwrap(),
        result = &mut attempt => panic!("no lookup: {result:?}"),
    };
    assert_eq!(call.method, GET);
    assert_eq!(call.payload, profile_request().query(false));
    let demand = generation.account_updates.revision();
    db.check_preference_slot(&before, 11).unwrap();

    // Drain the evidence read without polling the waiter into the final write.
    let checkpoint = client.checkpoint_save.lock().await;
    reply.send(lookup(accepted())).unwrap();
    while client.connect_lock.lock().now_or_never().is_some() {
        assert!(futures_util::poll!(&mut attempt).is_pending());
        tokio::task::yield_now().await;
    }
    drop(checkpoint);
    drop(client.connect_lock.lock().await);
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    while client.checkpoint_save.try_lock().is_ok()
        || db.try_capture_live_message_scope(USER).unwrap().is_some()
    {
        assert!(futures_util::poll!(&mut attempt).is_pending());
        tokio::task::yield_now().await;
    }
    if matches!(interrupt, Interrupt::Deadline) {
        tokio::time::pause();
        tokio::time::advance(budget + Duration::from_millis(100)).await;
        tokio::time::resume();
        assert!(matches!(attempt.await, Err(SendError::Rpc(error))
            if error.code() == crate::ErrorCode::DeadlineExceeded));
    } else {
        drop(attempt);
    }
    assert_eq!(generation.account_updates.revision(), demand);
    if matches!(interrupt, Interrupt::LoseWriteRace) {
        assert_eq!(
            sql.execute(
                "UPDATE outgoing_jobs SET revision=revision+1 WHERE job_id=?1",
                [JOB],
            )
            .unwrap(),
            1
        );
    }
    // Queue ahead of the withdrawal so replacement can race the actual handoff.
    let mut barrier = Box::pin(client.checkpoint_save.lock());
    assert!(futures_util::poll!(&mut barrier).is_pending());
    sql.execute_batch("COMMIT").unwrap();
    drop(sql);
    let checkpoint = barrier.await;
    let snapshot = |db: &Storage| db.profile_photo_snapshot(USER, &job.source, JOB).unwrap();
    let (settled, evidence) = snapshot(&db).unwrap();
    assert_eq!(settled.payload, job.payload);
    assert_eq!(settled.revision, job.revision + 1);
    db.check_preference_slot(&before, 11).unwrap();
    if matches!(interrupt, Interrupt::LoseWriteRace) {
        assert_eq!(settled.state, OutgoingState::ActionPending);
        assert_eq!(evidence, Some(status(1, 1).encode_to_vec()));
        assert_eq!(generation.account_updates.revision(), demand);
        assert!(profile.withdrawals.settled());
        drop(checkpoint);
    } else {
        assert_eq!(settled.state, OutgoingState::ActionSucceeded);
        assert_eq!(
            settled.response,
            p::SetProfilePhotoRequest::receipt(accepted())
        );
        assert_eq!(evidence, Some(accepted().encode_to_vec()));
        assert_eq!(
            generation.account_updates.revision(),
            [demand[0], demand[1] + 1]
        );
        assert!(!profile.withdrawals.settled());
        let replacement = matches!(interrupt, Interrupt::ReplaceBeforeWithdrawal).then(|| {
            db.clear_principal(USER).unwrap();
            seed_gallery(&db, &key, 9)
        });
        drop(checkpoint);
        profile.withdrawals.ready().await.unwrap();
        if let Some(replacement) = replacement {
            db.check_preference_slot(&replacement, 11).unwrap();
            assert!(snapshot(&db).is_none());
        } else {
            assert!(client
                .account()
                .local_owner_photo_gallery(42)
                .await
                .unwrap()
                .is_none());
            db.check_preference_slot(&before, 10).unwrap();
        }
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop((generation, client));
    while Arc::strong_count(&db) != 1 {
        tokio::task::yield_now().await;
    }
    drop(db);
    let reopened = Storage::open_existing(path, &identity).unwrap();
    let gallery = reopened.preference_snapshot(USER, &key).unwrap();
    let retained = snapshot(&reopened);
    match interrupt {
        Interrupt::ReplaceBeforeWithdrawal => assert!(retained.is_none()),
        _ => assert_eq!(retained, Some((settled, evidence))),
    }
    assert_eq!(
        gallery.entry(11).unwrap().payload().is_none(),
        matches!(interrupt, Interrupt::Drop | Interrupt::Deadline)
    );
    if matches!(interrupt, Interrupt::Drop | Interrupt::Deadline) {
        let (client, host, calls) = connect_with(reopened, |_| {}).await;
        let sending = client.sending();
        sending.recover_next_action(&mut VecDeque::new()).await;
        let local = sending
            .local_profile_photo_operation(42, JOB.into(), &job.payload)
            .await
            .unwrap();
        assert_eq!(local.state(), State::Accepted);
        assert!(matches!(local.retry().await, Err(SendError::Conflict)));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn profile_lookup_only_withdraws_on_first_accepted_transition() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let db = Storage::open_in_memory().unwrap();
        let (client, host, mut calls) = connect_fixture(db, |_| {}, true).await;
        let generation = client.session_generation().unwrap();
        let profile = generation.profile.get().unwrap();
        let key = profile.account_digest();
        let db = client.sqlite_storage().unwrap();
        let before = seed_gallery(&db, &key, 7);
        let sending = client.sending();
        let pending = submit_pending(&sending, &mut calls).await;
        let selector = profile_request().query(false);
        let get = || sending.get_profile_photo_update(JOB.into(), None);
        let foreign = p::ProfilePhotoUpdate {
            request_id: OTHER.into(),
            ..accepted()
        };
        let stale = p::ProfilePhotoUpdate {
            revision: 1,
            ..accepted()
        };
        let invalid = exchange(&mut calls, get(), GET, &selector, lookup(foreign)).await;
        assert!(matches!(invalid, Err(SendError::InvalidRequest)));
        let conflict = exchange(&mut calls, get(), GET, &selector, lookup(stale)).await;
        assert!(matches!(conflict, Err(SendError::Conflict)));
        assert_eq!(sending.get(JOB.into()).await.unwrap(), pending);
        profile.withdrawals.ready().await.unwrap();
        db.check_preference_slot(&before, 11).unwrap();

        let check = async |calls: &mut Requests, status| {
            exchange(calls, get(), GET, &selector, lookup(status))
                .await
                .unwrap()
        };
        let demand = generation.account_updates.revision();
        let settled = check(&mut calls, accepted()).await;
        profile.withdrawals.ready().await.unwrap();
        let withdrawn = db.preference_snapshot(USER, &key).unwrap();
        assert!(withdrawn.entry(11).unwrap().payload().is_none());
        let refreshed = seed_gallery(&db, &key, 9);
        assert_eq!(check(&mut calls, accepted()).await, settled);
        let disclosed = p::ProfilePhotoUpdate {
            reference_withheld: Some(false),
            photo_id: Some(73),
            ..accepted()
        };
        let updated = check(&mut calls, disclosed).await;
        assert_eq!(updated.revision, settled.revision + 1);
        profile.withdrawals.ready().await.unwrap();
        db.check_preference_slot(&refreshed, 11).unwrap();
        assert_eq!(
            generation.account_updates.revision(),
            [demand[0], demand[1] + 1]
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn profile_lookup_final_write_owns_gallery_repair() {
    for interrupt in [
        Interrupt::Drop,
        Interrupt::Deadline,
        Interrupt::ReplaceBeforeWithdrawal,
        Interrupt::LoseWriteRace,
    ] {
        tokio::time::timeout(Duration::from_secs(12), interrupted_lookup(interrupt))
            .await
            .unwrap_or_else(|_| panic!("lookup stalled: {interrupt:?}"));
    }
}
