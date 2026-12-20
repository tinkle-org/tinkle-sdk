//! Local profile admission and persistence across encrypted enrollment lifecycles.
use super::*;
use std::{future::Future, path::Path};
use tinkle_sdk::{SelfProfile, Storage, TinkleError};
use tokio::time::timeout;

async fn revision(pull: impl Future<Output = Result<Option<i64>, TinkleError>>) -> Option<i64> {
    timeout(Duration::from_secs(5), pull)
        .await
        .expect("profile revision timed out")
        .unwrap()
}

fn open(fixture: &Fixture, path: &Path) -> Client {
    Client::new_sqlite(
        fixture.config.clone(),
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    )
}

// A separate connection distinguishes a committed row from an in-memory notification.
fn committed_revision(path: &Path) -> Option<i64> {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT max(revision) FROM self_profile_v1", [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn owner(name: &str) -> SelfProfile {
    SelfProfile {
        user_id: 42,
        phone: "+12025550148".into(),
        display_name: name.into(),
    }
}

async fn assert_unavailable(client: &Client) {
    assert!(client.account().local_self_profile().await.is_err());
    assert!(client.account().subscribe_self_profile().await.is_err());
}

#[tokio::test]
async fn requires_sqlite_active_owner_and_conditional_store() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (cursor_only, store) = enrolled_fenced(&fixture).await;
    assert_unavailable(&cursor_only).await;
    cursor_only.stop().await;

    let bootstrap = open(&fixture, &path);
    bootstrap.set_principal_user_id(42).await;
    bootstrap.bind_enrollment_store(store).await.unwrap();
    assert_unavailable(&bootstrap).await;
    bootstrap.stop().await;

    // Restore the same ACTIVE bytes through the legacy interface, without a namespace.
    let client = open(&fixture, &path);
    client
        .restore_active_enrollment(fixture.store.clone())
        .await
        .unwrap();
    review_ready(&client).await;
    assert_unavailable(&client).await;
    assert!(fixture.state.lock().unwrap().profile_requests.is_empty());
    client.stop().await;
}

#[tokio::test]
async fn admission_and_one_shot_get_leave_a_local_miss_without_read_rpcs() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let client = open(&fixture, &path);
    activate_fenced(&client, FencedStore::new(fixture.store.clone())).await;
    let calls = fixture.state.lock().unwrap().application_calls;
    let account = client.account();
    assert_eq!(account.local_self_profile().await.unwrap(), None);
    let stream = account.subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(0));
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    assert!(fixture.state.lock().unwrap().profile_requests.is_empty());

    assert_eq!(account.get_self_profile().await.unwrap(), owner("Owner"));
    assert_eq!(account.local_self_profile().await.unwrap(), None);
    assert_eq!(committed_revision(&path), None);
    let waiting = stream.next();
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    stream.stop();
    assert_eq!(revision(waiting).await, None);
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls + 1);
    client.stop().await;
}

async fn synced(fixture: &Fixture, path: &Path) -> (Client, Arc<FencedStore>) {
    let client = open(fixture, path);
    let store = FencedStore::new(fixture.store.clone());
    activate_fenced(&client, store.clone()).await;
    let stream = client.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(0));
    client.start_foreground_sync().await.unwrap();
    let first = revision(stream.next()).await.unwrap();
    assert!(first > 0);
    assert_eq!(committed_revision(path), Some(first));
    assert_eq!(
        client.account().local_self_profile().await.unwrap(),
        Some(owner("Owner"))
    );
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    stream.stop();
    (client, store)
}

#[tokio::test]
async fn owner_details_share_profile_revision_and_do_not_enter_peer_search() {
    use tinkle_sdk::LocalUser;
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    fixture.state.lock().unwrap().profile_details = Some(("owner42", "Private details"));
    let (client, store) = synced(&fixture, &path).await;
    client.stop().await;
    drop(client);
    let reader = open(&fixture, &path);
    reader
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&reader).await;
    let calls = fixture.state.lock().unwrap().application_calls;
    let stream = reader.account().subscribe_self_profile().await.unwrap();
    let initial = revision(stream.next()).await.unwrap();
    assert!(
        matches!(reader.local_user_profile(42,42).await.unwrap(), LocalUser::Visible {profile}
        if profile.username.as_deref()==Some("owner42") && profile.about.as_deref()==Some("Private details") && profile.presence.is_none())
    );
    assert!(matches!(
        reader.local_users(42, vec![42]).await.unwrap()[0],
        LocalUser::Unknown { .. }
    ));
    assert!(reader.local_user_profile(77, 42).await.is_err());
    assert_eq!(calls, fixture.state.lock().unwrap().application_calls);
    hint(&fixture, 42).await;
    assert!(revision(stream.next()).await.unwrap() > initial);
    assert!(matches!(
        reader.local_user_profile(42, 42).await.unwrap(),
        LocalUser::Unknown { .. }
    ));
    fixture.state.lock().unwrap().profile_details = None;
    reader.start_foreground_sync().await.unwrap();
    revision(stream.next()).await.unwrap();
    assert!(
        matches!(reader.local_user_profile(42,42).await.unwrap(),LocalUser::Visible {profile} if profile.username.is_none() && profile.about.is_none())
    );
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42, 42]);
    reader.stop().await;
}

#[tokio::test]
async fn foreground_revisions_follow_commits_and_survive_cold_offline_restore() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (original, store) = synced(&fixture, &path).await;
    original.stop().await;
    drop(original);
    let first = committed_revision(&path).unwrap();
    fixture.state.lock().unwrap().profile_name = Some("Updated");

    let client = open(&fixture, &path);
    client
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&client).await;
    let calls = fixture.state.lock().unwrap().application_calls;
    let stream = client.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(first));
    assert_eq!(
        client.account().local_self_profile().await.unwrap(),
        Some(owner("Owner"))
    );
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    client.start_foreground_sync().await.unwrap();
    let second = revision(stream.next()).await.unwrap();
    assert!(second > first);
    assert_eq!(committed_revision(&path), Some(second));
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42, 42]);
    stream.stop();
    drop(stream);
    client.stop().await;
    drop(client);

    // Take the listener down before restoring, not just before the local read.
    fixture.task.abort();
    assert!((&mut fixture.task).await.unwrap_err().is_cancelled());
    let restored = open(&fixture, &path);
    let active = restored.restore_active_enrollment(store).await.unwrap();
    assert_eq!(active.state, DeviceEnrollmentState::Active as i32);
    assert!(!restored.is_connected().await);
    assert_eq!(
        restored.account().local_self_profile().await.unwrap(),
        Some(owner("Updated"))
    );
    let stream = restored.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(second));
    stream.stop();
    restored.stop().await;
}

#[tokio::test]
async fn logout_removes_the_committed_profile() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = synced(&fixture, &path).await;
    assert!(client.logout().await.unwrap());
    assert_unavailable(&client).await;
    assert_eq!(committed_revision(&path), None);
    client.stop().await;
}

#[tokio::test]
async fn retirement_on_restore_wipes_the_profile_before_returning() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = synced(&fixture, &path).await;
    client.stop().await;
    drop(client);
    retire_current(&fixture);
    let attempts = fixture.state.lock().unwrap().returning_attempts;
    let restored = open(&fixture, &path);
    assert!(matches!(
        restored.restore_active_enrollment(store).await,
        Err(TinkleError::SignedOut)
    ));
    assert_eq!(fixture.state.lock().unwrap().returning_attempts, attempts);
    assert_unavailable(&restored).await;
    assert_eq!(committed_revision(&path), None);
    restored.stop().await;
}

#[tokio::test]
async fn namespace_reset_does_not_expose_the_previous_same_user_profile() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = synced(&fixture, &path).await;
    client.stop().await;
    drop(client);
    // No logout or cache wipe: the fixture reuses the same user, session, handle and epochs.
    store.reset_namespace().await;
    assert!(committed_revision(&path).is_some());
    let fresh = open(&fixture, &path);
    activate_fenced(&fresh, store).await;
    assert_eq!(fresh.principal().await, "user:42");
    assert_eq!(fresh.account().local_self_profile().await.unwrap(), None);
    let stream = fresh.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(0));
    stream.stop();
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    fresh.stop().await;
}

async fn hint(fixture: &Fixture, user_id: i64) {
    notify(
        fixture,
        "UserChanged",
        UserChanged { user_id }.encode_to_vec(),
    )
    .await;
}

async fn notify(fixture: &Fixture, name: &str, value: Vec<u8>) {
    let host = fixture
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|host| !host.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
            value,
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn reconciliation_without_sync_withdraws_profile_across_reopen() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = synced(&fixture, &path).await;
    client.stop().await;
    drop(client);
    let reader = open(&fixture, &path);
    reader
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&reader).await;
    let stream = reader.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(1));
    notify(&fixture, "ReconciliationRequired", vec![]).await;
    assert_eq!(revision(stream.next()).await, Some(2));
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    reader.stop().await;
    drop(stream);
    drop(reader);
    fixture.task.abort();
    let _ = (&mut fixture.task).await;
    let offline = open(&fixture, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert_eq!(offline.account().local_self_profile().await.unwrap(), None);
    offline.stop().await;
}

#[tokio::test]
async fn pending_observer_recovers_a_missed_wake_from_another_sqlite_handle() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (writer, store) = synced(&fixture, &path).await;
    writer.stop().await;
    drop(writer);
    let reader = open(&fixture, &path);
    reader
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&reader).await;
    let account = reader.account();
    let stream = account.subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(1));
    let reader_wakes = reader.sqlite_storage().unwrap().chat_wakes();
    store.snapshot_gate.store(true, Ordering::SeqCst);
    let waiting = stream.next();
    tokio::pin!(waiting);
    // The unchanged read validates its namespace before and after reading SQLite.
    // Hold the following poll's validation: without the fallback timer it never arrives.
    for validation in 0..3 {
        timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = &mut waiting => panic!("unchanged profile unexpectedly delivered: {result:?}"),
                _ = store.snapshot_entered.notified() => (),
            }
        }).await.expect("observer never polled again without a local wake");
        if validation < 2 {
            store.snapshot_gate.store(true, Ordering::SeqCst);
            store.snapshot_released.notify_one();
        }
    }
    // Independent storage commits have no shared notification channel or runtime authority.
    assert!(!reader_wakes.has_changed().unwrap());
    let (deployment, enrollment): (String, String) = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT deployment,enrollment FROM self_profile_v1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let foreign = Storage::open(path.to_str().unwrap()).unwrap();
    let slot = foreign
        .profile_slot("user:42", &deployment, &enrollment)
        .unwrap();
    let row = slot
        .row
        .as_ref()
        .map(|row| tinkle_sdk_storage::self_profile::ProfileRow {
            phone: row.phone.clone(),
            display_name: "Repaired".into(),
            username: row.username.clone(),
            about: row.about.clone(),
        })
        .unwrap();
    foreign.commit_profile(slot, Some(row)).unwrap();
    assert!(!reader_wakes.has_changed().unwrap());
    store.snapshot_released.notify_one();
    let latest = revision(waiting).await;
    assert_eq!(latest, Some(2));
    assert_eq!(committed_revision(&path), latest);
    assert_eq!(
        account.local_self_profile().await.unwrap(),
        Some(owner("Repaired"))
    );
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42]);
    stream.stop();
    reader.stop().await;
}

#[tokio::test]
async fn command_hint_withdraws_before_repair_and_interruption_survives_offline_reopen() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = synced(&fixture, &path).await;
    let account = client.account();
    let stream = account.subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(1));
    let control = fixture.state.lock().unwrap().profile_control.clone();
    control.hold.store(true, Ordering::SeqCst);
    let reply = account
        .update_profile(UpdateProfileRequest {
            name: Some("Command result".into()),
            about: None,
        })
        .await
        .unwrap();
    assert_eq!(reply.profile.unwrap().name, "Command result");
    timeout(Duration::from_secs(3), control.entered.notified())
        .await
        .unwrap();
    assert_eq!(revision(stream.next()).await, Some(2));
    assert_eq!(committed_revision(&path), Some(2));
    assert_eq!(account.local_self_profile().await.unwrap(), None);
    timeout(Duration::from_secs(5), client.stop())
        .await
        .unwrap();
    control.released.notify_one();
    drop(stream);
    drop(client);
    fixture.task.abort();
    let _ = (&mut fixture.task).await;

    let offline = open(&fixture, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert_eq!(offline.account().local_self_profile().await.unwrap(), None);
    let stream = offline.account().subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(2));
    stream.stop();
    offline.stop().await;
    let state = fixture.state.lock().unwrap();
    assert_eq!(state.profile_updates, 1);
    assert_eq!(state.profile_requests, [42, 42]);
}

#[tokio::test]
async fn new_hint_during_repair_rejects_the_older_result() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = synced(&fixture, &path).await;
    let control = fixture.state.lock().unwrap().profile_control.clone();
    control.hold.store(true, Ordering::SeqCst);
    let account = client.account();
    let stream = account.subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(1));
    hint(&fixture, 77).await;
    hint(&fixture, 42).await;
    timeout(Duration::from_secs(3), control.entered.notified())
        .await
        .unwrap();
    assert_eq!(revision(stream.next()).await, Some(2));
    assert_eq!(account.local_self_profile().await.unwrap(), None);
    fixture.state.lock().unwrap().profile_name = Some("Current");
    hint(&fixture, 42).await;
    let mut latest = revision(stream.next()).await;
    if latest == Some(3) {
        latest = revision(stream.next()).await;
    }
    assert_eq!(latest, Some(4));
    control.released.notify_one();
    for _ in 0..10 {
        assert_eq!(
            account.local_self_profile().await.unwrap(),
            Some(owner("Current"))
        );
    }
    assert_eq!(fixture.state.lock().unwrap().profile_requests, [42, 42, 42]);
    client.stop().await;
}

#[tokio::test]
async fn changed_namespace_during_local_read_fails_closed() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, store) = synced(&fixture, &dir.path().join("cache.sqlite")).await;
    store.snapshot_gate.store(true, Ordering::SeqCst);
    let account = client.account();
    let (result, ()) = tokio::join!(account.local_self_profile(), async {
        timeout(Duration::from_secs(3), store.snapshot_entered.notified())
            .await
            .unwrap();
        store.reset_namespace().await;
        store.snapshot_released.notify_one();
    });
    assert!(matches!(result, Err(TinkleError::SecureStore)));
    assert_unavailable(&client).await;
    client.stop().await;
}

#[tokio::test]
async fn withheld_phone_on_reconnect_withdraws_previous_profile() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = synced(&fixture, &path).await;
    client.stop().await;
    drop(client);
    fixture.state.lock().unwrap().profile_withheld = true;
    let restored = open(&fixture, &path);
    restored.restore_active_enrollment(store).await.unwrap();
    review_ready(&restored).await;
    let account = restored.account();
    let stream = account.subscribe_self_profile().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(1));
    restored.start_foreground_sync().await.unwrap();
    assert_eq!(revision(stream.next()).await, Some(2));
    assert_eq!(account.local_self_profile().await.unwrap(), None);
    assert_eq!(restored.principal().await, "user:42");
    restored.stop().await;
}
