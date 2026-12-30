use super::*;
use crate::{
    cache_projector::project_message_to_ops, client::parse_target_key, OutgoingState, SendRetry,
};
use p::update::Change;
use tinkle_sdk_storage::{cloud::Pass, CacheOps, StorageError};

const JOB: &str = "retained-photo";
const REMOVED: &str = "target:room:7";
const REVOKED: &str = "target:room:8";
const INDEPENDENT: &str = "target:room:9";

fn message(target: &str, id: i64) -> p::Message {
    p::Message {
        target: Some(parse_target_key(target).unwrap()),
        from_id: 3,
        message_id: id,
        accept_seq: Some(id),
        body_revision: Some(1),
        message: "sibling".into(),
        ..Default::default()
    }
}

fn original(target: &str) -> CacheOps {
    let mut ops = project_message_to_ops(target, &message(target, 51)).unwrap();
    ops.dialogs.clear();
    ops
}

fn siblings() -> Vec<p::Update> {
    // Neither loss of access nor the removal can hide an incorrectly released addition.
    [
        Change::MessageAdded(p::MessageAdded {
            message: Some(message(INDEPENDENT, 52)),
        }),
        Change::MessagesRemoved(p::MessagesRemoved {
            target: Some(parse_target_key(REMOVED).unwrap()),
            removals: vec![p::MessageRemoval {
                message_id: 51,
                scope: 1,
                message_revision: None,
            }],
        }),
        Change::ConversationAccessChanged(p::ConversationAccessChanged {
            target: Some(parse_target_key(REVOKED).unwrap()),
        }),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

fn block_withdrawal_queues(db: &Storage, path: &str) {
    for target in [REMOVED, REVOKED] {
        let proof = db.capture_message_scope(OWNER, target).unwrap();
        db.apply_journal_page_with_scope(OWNER, target, &original(target), 101, &proof)
            .unwrap();
    }
    // Keep the positive target writable even in the interrupted case.
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER block_primary BEFORE INSERT ON message_repairs_v1
             WHEN NEW.target IN ('{REMOVED}', '{REVOKED}') BEGIN SELECT RAISE(ABORT,'blocked'); END;
             CREATE TRIGGER block_retry BEFORE INSERT ON message_retry_v1
             WHEN NEW.target IN ('{REMOVED}', '{REVOKED}') BEGIN SELECT RAISE(ABORT,'blocked'); END;"
        ))
        .unwrap();
}

fn check_messages(db: &Storage, deployment: &str, settled: bool) {
    for target in [REMOVED, REVOKED] {
        assert!(db.cached_message_ids(OWNER, target).unwrap().is_empty());
        assert!(!db.stream_state(OWNER, target).unwrap().valid);
        assert_eq!(db.load_journal(OWNER, target).unwrap(), Some(101));
    }
    assert!(db.stream_state(OWNER, INDEPENDENT).unwrap().valid);
    let ids = db.cached_message_ids(OWNER, INDEPENDENT).unwrap();
    assert_eq!(ids, if settled { vec![52] } else { vec![] });
    assert_eq!(db.load_journal(OWNER, INDEPENDENT).unwrap(), None);
    assert!(db.message_repairs_pending(OWNER, deployment).unwrap());
    assert!(!db.message_repairs_pending("user:43", deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
}

fn check_repair(db: &Storage, path: &str, deployment: &str, incarnation: u64) {
    let pass = Pass {
        principal: OWNER.into(),
        incarnation,
        id: 1,
    };
    pass.begin(db).unwrap();
    let position = pass.position(db, deployment).unwrap();
    assert!(position.checkpoint().is_none());
    assert!(matches!(
        pass.claim_message_repairs(db, deployment, ""),
        Err(StorageError::Unavailable(_))
    ));
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER block_primary; DROP TRIGGER block_retry;")
        .unwrap();
    pass.claim_message_repairs(db, deployment, "").unwrap();
    // The same ID can return with renewed access, but not after explicit removal.
    let restore = |target| {
        let proof = pass
            .message_access_read(db, deployment, target)
            .unwrap()
            .unwrap();
        pass.restore_message_access(db, deployment, &proof, &original(target), || true)
    };
    assert!(matches!(
        restore(REMOVED),
        Err(StorageError::CacheScopeChanged)
    ));
    restore(REVOKED).unwrap();
    assert_eq!(db.cached_message_ids(OWNER, REVOKED).unwrap(), [51]);
    assert!(db.cached_message_ids(OWNER, REMOVED).unwrap().is_empty());
}

async fn submit_pending(client: &Client, calls: &mut Requests) -> p::ProfilePhotoUpdate {
    let pending = p::ProfilePhotoUpdate {
        request_id: request().request_id,
        state: p::ProfilePhotoUpdateState::Pending as i32,
        revision: 1,
        ..Default::default()
    };
    let response = p::SetProfilePhotoResponse {
        photo_update: Some(pending.clone()),
        ..Default::default()
    };
    let sending = client.sending();
    let (result, ()) = tokio::join!(sending.resume(JOB.into(), SendRetry::Never, None), async {
        let (rpc, reply) = calls.recv().await.unwrap();
        assert_eq!(rpc.method, SET_PROFILE_PHOTO);
        assert!(rpc.payload == request().encode_to_vec());
        assert!(reply.send(response.encode_to_vec()).is_ok());
    });
    assert_eq!(result.unwrap().state, OutgoingState::ActionPending);
    pending
}

async fn exercise(cancel: bool, interrupt: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let db = Arc::new(Storage::open(path).unwrap());
    let identity = db.authored_cache_identity().unwrap();
    let (client, host, mut calls) = connected(db.clone()).await;
    let generation = client.session_generation().unwrap();
    let profile = generation.profile.get().unwrap();
    let key = profile.account_digest();
    let gallery = seed_gallery(&db, &key);
    let deployment = client.recipient_deployment().await.unwrap();
    block_withdrawal_queues(&db, path);
    assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());

    let sending = client.sending();
    let request = request();
    let job = sending
        .enqueue_profile_photo(JOB.into(), request.clone())
        .await
        .unwrap();
    let snapshot = |db: &Storage| {
        db.profile_photo_snapshot(OWNER, &job.source, JOB)
            .unwrap()
            .unwrap()
    };
    let prior = if cancel {
        let pending = submit_pending(&client, &mut calls).await;
        db.check_preference_slot(&gallery, 11).unwrap();
        Some(pending.encode_to_vec())
    } else {
        None
    };

    let mut attempt = Box::pin(async {
        if cancel {
            sending.cancel_profile_photo_update(JOB.into(), None).await
        } else {
            sending.resume(JOB.into(), SendRetry::Never, None).await
        }
    });
    let (rpc, reply) = tokio::select! {
        call = calls.recv() => call.unwrap(),
        _ = &mut attempt => panic!("retained command completed before dispatch"),
    };
    let before = snapshot(&db);
    assert!(before.1 == prior);
    assert_eq!(before.0.target_key, "target:user:42");
    assert!(before.0.payload == request.encode_to_vec());
    let mut status = succeeded(&request);
    let wire = if cancel {
        assert_eq!(rpc.method, CANCEL_PROFILE_PHOTO_UPDATE);
        assert!(rpc.payload == cancel_request().encode_to_vec());
        assert_eq!(before.0.state, OutgoingState::ActionPending);
        status.revision = 2;
        p::CancelProfilePhotoUpdateResponse {
            photo_update: Some(status.clone()),
            updates: siblings(),
        }
        .encode_to_vec()
    } else {
        assert_eq!(rpc.method, SET_PROFILE_PHOTO);
        assert!(rpc.payload == job.payload);
        assert_eq!(before.0.state, OutgoingState::ActionDispatching);
        assert!(before.0.response.is_empty());
        success(&request, siblings())
    };

    // The first settlement read takes the connection gate after handing off the
    // negatives. Neither that read nor the detached writer can pass the checkpoint.
    let checkpoint = client.checkpoint_save.lock().await;
    assert!(client.connect_lock.lock.try_lock().is_ok());
    assert!(reply.send(wire).is_ok());
    while client.connect_lock.lock.try_lock().is_ok() {
        assert!(futures_util::poll!(&mut attempt).is_pending());
        tokio::task::yield_now().await;
    }
    let held = || {
        for target in [REMOVED, REVOKED] {
            assert_eq!(db.cached_message_ids(OWNER, target).unwrap(), [51]);
        }
        assert!(db
            .cached_message_ids(OWNER, INDEPENDENT)
            .unwrap()
            .is_empty());
        assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
        assert!(snapshot(&db) == before);
    };
    held();
    let expected = if interrupt {
        drop(attempt);
        host.close().await;
        generation.closed.cancelled().await;
        assert!(!generation.open.load(Ordering::SeqCst));
        held();
        drop(checkpoint);
        drop(client.connect_lock.lock().await);
        while !db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
        before
    } else {
        drop(checkpoint);
        let accepted = attempt.await.unwrap();
        assert_eq!(accepted.state, OutgoingState::ActionSucceeded);
        assert_eq!(accepted.revision, before.0.revision + 1);
        assert!(accepted.payload == job.payload);
        let receipt = p::SetProfilePhotoResponse::decode(&*accepted.response).unwrap();
        assert!(receipt.updates.is_empty() && receipt.photo.is_none());
        assert!(receipt.photo_update.as_ref() == Some(&status));
        host.close().await;
        (accepted, Some(status.encode_to_vec()))
    };
    profile.withdrawals.ready().await.unwrap();
    check_messages(&db, &deployment, !interrupt);
    assert!(snapshot(&db) == expected);
    assert!(matches!(
        db.check_preference_slot(&gallery, 11),
        Err(StorageError::CacheScopeChanged)
    ));
    assert!(calls.is_empty());
    client.close().await;
    drop((client, generation));
    while Arc::strong_count(&db) != 1 {
        tokio::task::yield_now().await;
    }
    drop(db);

    let db = Storage::open_existing(path, &identity).unwrap();
    check_messages(&db, &deployment, !interrupt);
    let after = db.preference_snapshot(OWNER, &key).unwrap();
    assert!(after.entry(11).unwrap().payload().is_none());
    assert!(snapshot(&db) == expected);
    check_repair(&db, path, &deployment, job.cache_incarnation);
    assert!(snapshot(&db) == expected);
}

#[tokio::test]
async fn retained_profile_withdrawals_survive_waiter_drop_socket_close_and_blocked_queues() {
    for cancel in [false, true] {
        timeout(WAIT, exercise(cancel, true))
            .await
            .unwrap_or_else(|_| panic!("withdrawal stalled (cancel={cancel})"));
    }
}

#[tokio::test]
async fn profile_write_fault_fences_reads_without_starving_another_client() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fault.sqlite");
        let path = path.to_str().unwrap();
        let db = Arc::new(Storage::open(path).unwrap());
        let (mut client, host, mut calls) = connected(db.clone()).await;
        client.photo_deliveries = Arc::new(Semaphore::new(1));
        let slots = client.photo_deliveries.clone();
        let other_db = Arc::new(Storage::open_in_memory().unwrap());
        let (other, other_host, mut other_calls) = connected(other_db).await;
        let deployment = client.recipient_deployment().await.unwrap();
        block_withdrawal_queues(&db, path);
        let sql = rusqlite::Connection::open(path).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER block_guard BEFORE INSERT ON message_negative_v1
            BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
        let chat = client.chat(crate::ChatId::Room(7)).unwrap();
        assert!(chat.local_message(51).await.unwrap().messages[0].is_some());
        let signal = Arc::new(Notify::new());
        let account = client.account();
        let mut attempt = Box::pin(
            NEGATIVES_HANDED_OFF.scope(signal.clone(), account.set_profile_photo(request())),
        );
        let (_, response) = tokio::select! {
            call = calls.recv() => call.unwrap(),
            _ = &mut attempt => panic!("Set did not dispatch"),
        };
        response.send(success(&request(), siblings())).unwrap();
        tokio::select! {
            _ = signal.notified() => (),
            _ = &mut attempt => panic!("lost withdrawal"),
        }
        drop(attempt);
        assert!(timeout(Duration::from_millis(60), slots.acquire())
            .await
            .is_err());
        assert!(chat.local_message(51).await.is_err());
        assert_eq!(db.cached_message_ids(OWNER, REMOVED).unwrap(), [51]);
        let sending = client.sending();
        sending
            .enqueue_profile_photo(JOB.into(), request())
            .await
            .unwrap();
        assert!(matches!(
            sending.resume(JOB.into(), SendRetry::Never, None).await,
            Err(crate::SendError::Busy)
        ));
        assert!(calls.is_empty());
        let other_account = other.account();
        let (result, ()) = tokio::join!(other_account.set_profile_photo(request()), async {
            let (_, reply) = other_calls.recv().await.unwrap();
            reply.send(success(&request(), vec![])).unwrap();
        });
        result.unwrap();
        sql.execute_batch("DROP TRIGGER block_guard").unwrap();
        drop(slots.acquire().await.unwrap());
        assert_eq!(client.pending_message_withdrawals.load(Ordering::SeqCst), 0);
        check_messages(&db, &deployment, false);
        assert_eq!(submit_pending(&client, &mut calls).await.state, 1);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        other.close().await;
        other_host.close().await;
        drop((sql, client, db));
        let reopened = Storage::open(path).unwrap();
        check_messages(&reopened, &deployment, false);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn direct_cancel_retries_failed_cache_read_before_releasing_withdrawals() {
    for replace in [false, true] {
        timeout(WAIT, async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cancel.sqlite");
            let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
            let (mut client, host, mut calls) = connected(db.clone()).await;
            let slots = Arc::new(Semaphore::new(1));
            client.photo_deliveries = slots.clone();
            let generation = client.session_generation().unwrap();
            let profile = generation.profile.get().unwrap();
            let gallery = seed_gallery(&db, &profile.account_digest());
            let seed = || {
                let proof = db.capture_message_scope(OWNER, REMOVED).unwrap();
                db.apply_journal_page_with_scope(OWNER, REMOVED, &original(REMOVED), 101, &proof)
                    .unwrap();
            };
            seed();
            let signal = Arc::new(Notify::new());
            let account = client.account();
            let mut attempt = Box::pin(NEGATIVES_HANDED_OFF.scope(
                signal.clone(),
                account.cancel_profile_photo_update(cancel_request(), None),
            ));
            let (_, reply) = tokio::select! {
                call = calls.recv() => call.unwrap(),
                _ = &mut attempt => panic!("Cancel did not dispatch"),
            };
            let checkpoint = client.checkpoint_save.lock().await;
            let sql = rusqlite::Connection::open(&path).unwrap();
            sql.execute_batch("ALTER TABLE cache_incarnations RENAME TO unavailable_cache")
                .unwrap();
            reply
                .send(
                    p::CancelProfilePhotoUpdateResponse {
                        photo_update: Some(succeeded(&request())),
                        updates: siblings(),
                    }
                    .encode_to_vec(),
                )
                .unwrap();
            tokio::select! {
                _ = signal.notified() => (),
                _ = &mut attempt => panic!("missing withdrawal handoff"),
            }
            drop(attempt);
            drop(checkpoint);
            assert!(timeout(Duration::from_millis(80), slots.acquire())
                .await
                .is_err());
            assert_eq!(client.pending_message_withdrawals.load(Ordering::SeqCst), 1);
            let checkpoint = client.checkpoint_save.lock().await;
            sql.execute_batch("ALTER TABLE unavailable_cache RENAME TO cache_incarnations")
                .unwrap();
            if replace {
                db.clear_principal(OWNER).unwrap();
                seed();
            }
            drop(checkpoint);
            drop(slots.acquire().await.unwrap());
            profile.withdrawals.ready().await.unwrap();
            assert_eq!(client.pending_message_withdrawals.load(Ordering::SeqCst), 0);
            assert_eq!(
                db.cached_message_ids(OWNER, REMOVED).unwrap().is_empty(),
                !replace
            );
            assert!(db
                .cached_message_ids(OWNER, INDEPENDENT)
                .unwrap()
                .is_empty());
            if !replace {
                assert!(db.check_preference_slot(&gallery, 11).is_err());
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn retained_profile_settlement_releases_independent_addition() {
    for cancel in [false, true] {
        timeout(WAIT, exercise(cancel, false))
            .await
            .unwrap_or_else(|_| panic!("settlement stalled (cancel={cancel})"));
    }
}
