//! Recreate the coordinator and reopen SQLite with the same protected namespace.
use super::*;
use std::path::Path;
use tinkle_sdk::{DeleteAccountOutcome, Storage, TinkleError};

fn open(fixture: &Fixture, path: &Path) -> Client {
    Client::new_sqlite(
        fixture.config.clone(),
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    )
}

fn guards(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM account_deletion_v1 WHERE principal='user:42'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

const AFTER_LOST_REPLY: i32 = 74;

async fn restore_child() -> Client {
    let (config, source, store) = disk_child_inputs();
    let path = store.path.with_extension("sqlite");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let client = Client::new_sqlite(config, source, Arc::new(db));
    client
        .restore_active_enrollment(Arc::new(store))
        .await
        .unwrap();
    review_ready(&client).await;
    client
}

#[tokio::test]
#[ignore = "subprocess helper for deletion_guard_survives_process_exit"]
async fn lose_reply_child() {
    let client = restore_child().await;
    assert_eq!(
        client.account().delete_account().await.unwrap(),
        DeleteAccountOutcome::Unconfirmed
    );
    assert!(!client.is_signed_out());
    // No graceful shutdown, cache close or deferred cleanup.
    std::process::exit(AFTER_LOST_REPLY);
}

#[tokio::test]
#[ignore = "subprocess helper for deletion_guard_survives_process_exit"]
async fn reject_replay_child() {
    let client = restore_child().await;
    assert!(matches!(
        client.account().delete_account().await,
        Err(TinkleError::Configuration(_))
    ));
    assert!(!client.is_signed_out());
    client.stop().await;
}

#[tokio::test]
#[ignore = "subprocess helper for deletion_guard_survives_process_exit"]
async fn local_logout_child() {
    // Do not call delete_account here: only the durable guard can suppress Logout.
    let client = restore_child().await;
    assert!(!client.logout().await.unwrap());
    assert_eq!(
        client.session_status().await.cleanup,
        tinkle_sdk::SessionCleanup::Complete
    );
    client.stop().await;
}

#[tokio::test]
async fn deletion_guard_survives_process_exit() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(retirement_store::DiskStore::with_events(
        dir.path().join("namespace.json"),
        fixture.store.events.clone(),
    ));
    let path = store.path.with_extension("sqlite");
    let client = open(&fixture, &path);
    activate_fenced(&client, store.clone()).await;
    client.stop().await;
    drop(client);
    let before = store.namespace_snapshot().await.unwrap().unwrap();
    assert_eq!(guards(&path), 0);
    fixture.state.lock().unwrap().lose_deletion_reply = true;
    assert_eq!(
        run_disk_child(&fixture, &store, "deletion_restart::lose_reply_child")
            .await
            .code(),
        Some(AFTER_LOST_REPLY)
    );
    assert_eq!(guards(&path), 1);
    fixture.state.lock().unwrap().lose_deletion_reply = false;
    let retained = store.namespace_snapshot().await.unwrap().unwrap();
    assert_eq!(retained.incarnation, before.incarnation);
    assert_eq!(retained.revision, before.revision);
    assert!(!retained.cleanup_pending && retained.active.is_some());
    let admissions = fixture.state.lock().unwrap().returning_admissions;
    assert!(
        run_disk_child(&fixture, &store, "deletion_restart::reject_replay_child")
            .await
            .success()
    );
    assert_eq!(
        fixture.state.lock().unwrap().returning_admissions,
        admissions + 1
    );
    assert_eq!(guards(&path), 1);
    assert!(
        run_disk_child(&fixture, &store, "deletion_restart::local_logout_child")
            .await
            .success()
    );
    assert_eq!(guards(&path), 0);
    let erased = store.namespace_snapshot().await.unwrap().unwrap();
    assert!(erased.cleanup_pending && erased.active.is_none() && !erased.has_pending);
    let state = fixture.state.lock().unwrap();
    assert_eq!(state.returning_admissions, admissions + 2);
    assert_eq!((state.deletions, state.logouts), (1, 0));
}

#[tokio::test]
async fn lost_reply_blocks_replay_and_direct_logout_after_reopen() {
    for retry_delete in [false, true] {
        let fixture = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let store = FencedStore::new(fixture.store.clone());
        let client = open(&fixture, &path);
        activate_fenced(&client, store.clone()).await;
        fixture.state.lock().unwrap().lose_deletion_reply = true;
        assert_eq!(
            client.account().delete_account().await.unwrap(),
            DeleteAccountOutcome::Unconfirmed
        );
        client.stop().await;
        drop(client);
        assert_eq!(guards(&path), 1);
        let restored = open(&fixture, &path);
        restored
            .restore_active_enrollment(store.clone())
            .await
            .unwrap();
        review_ready(&restored).await;
        if retry_delete {
            assert!(matches!(
                restored.account().delete_account().await,
                Err(TinkleError::Configuration(_))
            ));
            assert!(!restored.is_signed_out());
            assert_eq!(guards(&path), 1);
        }
        assert!(!restored.logout().await.unwrap());
        assert_eq!(guards(&path), 0);
        assert!(store
            .namespace_snapshot()
            .await
            .unwrap()
            .unwrap()
            .active
            .is_none());
        restored.stop().await;
        let state = fixture.state.lock().unwrap();
        assert_eq!((state.deletions, state.logouts), (1, 0));
    }
}

#[tokio::test]
async fn confirmed_deletion_survives_interrupted_protected_cleanup() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let store = FencedStore::new(fixture.store.clone());
    let client = open(&fixture, &path);
    activate_fenced(&client, store.clone()).await;
    store.fail_finish.store(true, Ordering::SeqCst);
    assert!(matches!(
        client.account().delete_account().await,
        Err(TinkleError::SecureStore)
    ));
    client.stop().await;
    drop(client);
    assert_eq!(guards(&path), 1);
    let marked = open(&fixture, &path);
    assert!(marked
        .restore_active_enrollment(store.clone())
        .await
        .is_err());
    marked.stop().await;
    drop(marked);

    // Model the earlier crash window: confirmation arrived but begin_clear never committed.
    store.state.lock().await.1 = false;
    store.fail_finish.store(false, Ordering::SeqCst);
    let restored = open(&fixture, &path);
    restored.restore_active_enrollment(store).await.unwrap();
    review_ready(&restored).await;
    assert!(!restored.logout().await.unwrap());
    assert_eq!(guards(&path), 0);
    restored.stop().await;
    let state = fixture.state.lock().unwrap();
    assert_eq!((state.deletions, state.logouts), (1, 0));
}

#[tokio::test]
async fn replacement_namespace_does_not_inherit_the_previous_logout_guard() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let store = FencedStore::new(fixture.store.clone());
    let client = open(&fixture, &path);
    activate_fenced(&client, store.clone()).await;
    fixture.state.lock().unwrap().lose_deletion_reply = true;
    assert_eq!(
        client.account().delete_account().await.unwrap(),
        DeleteAccountOutcome::Unconfirmed
    );
    client.stop().await;
    drop(client);
    store.reset_namespace().await;
    let replacement = open(&fixture, &path);
    activate_fenced(&replacement, store).await;
    assert_eq!(guards(&path), 1);
    assert!(replacement.logout().await.unwrap());
    assert_eq!(guards(&path), 0);
    replacement.stop().await;
    let state = fixture.state.lock().unwrap();
    assert_eq!((state.deletions, state.logouts), (1, 1));
}
