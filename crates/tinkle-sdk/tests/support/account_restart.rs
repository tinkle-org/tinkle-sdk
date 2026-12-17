//! SDK-owned runtime markers, encrypted hint acceptance and real process death.
use super::*;
use tinkle_sdk::TinkleError;

const CRASH_AFTER_HINT: i32 = 75;
const JOURNAL: &str = "target:room:7";

fn marker(db: &rusqlite::Connection) -> Option<String> {
    use rusqlite::OptionalExtension;
    db.query_row(
        "SELECT token FROM account_runtime_v1 WHERE principal='user:42'",
        [],
        |r| r.get(0),
    )
    .optional()
    .unwrap()
}

fn profile_visible(db: &rusqlite::Connection) -> bool {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM self_profile_v1 WHERE principal='user:42' AND phone IS NOT NULL)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

async fn accept_owner_hint(client: &Client) {
    timeout(
        WAIT,
        client.account().update_profile(UpdateProfileRequest {
            name: Some("Requested".into()),
            about: None,
        }),
    )
    .await
    .expect("encrypted command did not return while the negative writer was held")
    .unwrap();
}

async fn assert_unknown(client: &Client) {
    assert!(client
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        client.local_user_profile(OWNER, OWNER).await.unwrap(),
        LocalUser::Unknown { user_id: OWNER }
    ));
    assert!(matches!(
        client.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { user_id: PEER }
    ));
    assert!(client
        .local_contacts(OWNER, String::new(), 0, 10)
        .await
        .unwrap()
        .is_none());
    assert!(client
        .local_saved_contacts(OWNER, String::new(), 0, 10)
        .await
        .unwrap()
        .is_none());
    assert!(client
        .local_is_blocked(OWNER, PEER)
        .await
        .unwrap()
        .is_none());
    let account = client.account();
    for topic in [PrivacyTopic::Calls, PrivacyTopic::Presence] {
        assert!(account
            .local_privacy_preference(OWNER, topic)
            .await
            .unwrap()
            .is_none());
    }
    for category in [
        NotificationCategory::Users,
        NotificationCategory::Groups,
        NotificationCategory::Channels,
    ] {
        assert!(account
            .local_notification_preference(OWNER, category)
            .await
            .unwrap()
            .is_none());
    }
    assert!(account
        .local_sensitive_content(OWNER)
        .await
        .unwrap()
        .is_none());
    assert!(account
        .local_owner_photo_gallery(OWNER)
        .await
        .unwrap()
        .is_none());
    assert!(account
        .local_session_summaries(OWNER)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "subprocess helper for abrupt_exit_after_accepted_hint_recovers_offline"]
async fn accepted_hint_crash_child() {
    let (config, source, store) = disk_child_inputs();
    let path = store.path.with_extension("sqlite");
    let client = Client::new_sqlite(
        config,
        source,
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client
        .restore_active_enrollment(Arc::new(store))
        .await
        .unwrap();
    review_ready(&client).await;
    let db = rusqlite::Connection::open(path).unwrap();
    assert!(marker(&db).is_some());
    assert!(profile_visible(&db));
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    // Returning the command proves route_hints accepted its owner hint, not merely that
    // the server sent a notification. The writer lock excludes every negative commit.
    accept_owner_hint(&client).await;
    assert!(profile_visible(&db));
    assert!(marker(&db).is_some());
    std::process::exit(CRASH_AFTER_HINT);
}

#[tokio::test]
async fn abrupt_exit_after_accepted_hint_recovers_offline() {
    let mut fixture = Fixture::new().await;
    fixture.state.lock().unwrap().account_data.peer = Some("Ari");
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(retirement_store::DiskStore::with_events(
        dir.path().join("namespace.json"),
        fixture.store.events.clone(),
    ));
    let path = store.path.with_extension("sqlite");
    let writer = open(&fixture, &path);
    activate_fenced(&writer, store.clone()).await;
    writer.start_foreground_sync().await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| coverage(&db) == (1, 12) && profile_visible(&db)).await;
    writer
        .sqlite_storage()
        .unwrap()
        .save_journal("user:42", JOURNAL, 17)
        .unwrap();
    writer.stop().await;
    drop(writer);
    assert!(marker(&db).is_none());
    let protected = store.namespace_snapshot().await.unwrap().unwrap();
    let otp_events = || {
        fixture
            .store
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(**event, "sign-in" | "send-code"))
            .count()
    };
    let otp_before = otp_events();
    assert_eq!(otp_before, 1);
    assert_eq!(
        run_disk_child(
            &fixture,
            &store,
            "account_state::restart::accepted_hint_crash_child"
        )
        .await
        .code(),
        Some(CRASH_AFTER_HINT)
    );
    assert!(marker(&db).is_some());
    assert!(
        profile_visible(&db),
        "child committed its negative write before death"
    );
    assert_eq!(coverage(&db), (1, 12));
    assert_eq!(fixture.state.lock().unwrap().profile_updates, 1);
    let retained = store.namespace_snapshot().await.unwrap().unwrap();
    assert_eq!(retained.incarnation, protected.incarnation);
    assert_eq!(retained.revision, protected.revision);
    assert!(retained.active.is_some() && !retained.has_pending && !retained.cleanup_pending);
    assert_eq!(
        otp_events(),
        otp_before,
        "restart replayed OTP authentication"
    );
    fixture.task.abort();
    let _ = (&mut fixture.task).await;
    let calls = fixture.state.lock().unwrap().application_calls;
    let offline = open(&fixture, &path);
    offline
        .restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
            store.path.clone(),
        )))
        .await
        .unwrap();
    assert!(!offline.is_connected().await);
    assert_eq!(offline.principal().await, "user:42");
    assert_unknown(&offline).await;
    assert_eq!(coverage(&db), (0, 0));
    assert!(marker(&db).is_none());
    assert_eq!(
        offline
            .sqlite_storage()
            .unwrap()
            .load_journal("user:42", JOURNAL)
            .unwrap(),
        Some(17)
    );
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    assert_eq!(otp_events(), otp_before);
    offline.stop().await;
}

#[tokio::test]
async fn takeover_rejects_old_runtime_and_old_stop_cannot_disarm_replacement() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (old, store) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| profile_visible(&db)).await;
    let first = marker(&db).unwrap();
    let stream = old.account().subscribe_self_profile().await.unwrap();
    assert!(stream.next().await.unwrap().is_some());
    let replacement = open(&fixture, &path);
    replacement.restore_active_enrollment(store).await.unwrap();
    review_ready(&replacement).await;
    let second = marker(&db).unwrap();
    assert_ne!(first, second);
    assert!(!profile_visible(&db));
    assert!(matches!(
        old.account().local_self_profile().await,
        Err(TinkleError::Sync(_)) | Err(TinkleError::NotConnected(_))
    ));
    assert_eq!(timeout(WAIT, stream.next()).await.unwrap().unwrap(), None);
    timeout(WAIT, old.stop()).await.unwrap();
    assert_eq!(marker(&db), Some(second.clone()));
    assert!(replacement
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_none());
    // Rearm the same SDK owner, then certify only that newer interval on stop.
    replacement.reconnect().await.unwrap();
    review_ready(&replacement).await;
    let third = marker(&db).unwrap();
    assert_ne!(second, third);
    assert!(replacement
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_none());
    timeout(WAIT, replacement.stop()).await.unwrap();
    assert!(marker(&db).is_none());
}

#[tokio::test]
async fn failed_negative_write_cannot_certify_clean_stop() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| profile_visible(&db)).await;
    let armed = marker(&db).unwrap();
    db.execute_batch("CREATE TRIGGER fail_profile_withdrawal BEFORE UPDATE OF phone ON self_profile_v1 WHEN NEW.phone IS NULL BEGIN SELECT RAISE(ABORT,'injected negative failure'); END;").unwrap();
    accept_owner_hint(&client).await;
    timeout(WAIT, client.stop()).await.unwrap();
    assert_eq!(marker(&db), Some(armed));
    assert!(profile_visible(&db));
    drop(client);
    db.execute_batch("DROP TRIGGER fail_profile_withdrawal")
        .unwrap();
    fixture.task.abort();
    let _ = (&mut fixture.task).await;
    let offline = open(&fixture, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert_unknown(&offline).await;
    assert!(marker(&db).is_none());
    offline.stop().await;
}

#[tokio::test]
async fn held_negative_write_and_cancelled_stop_keep_runtime_armed_until_joined() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| profile_visible(&db)).await;
    let armed = marker(&db).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    accept_owner_hint(&client).await;
    {
        let stop = client.stop();
        tokio::pin!(stop);
        assert!(futures_util::poll!(&mut stop).is_pending());
        assert_eq!(marker(&db), Some(armed.clone()));
        assert!(profile_visible(&db));
        // Cancelling the waiter is not proof that a blocking writer joined.
    }
    assert_eq!(marker(&db), Some(armed));
    db.execute_batch("ROLLBACK").unwrap();
    timeout(WAIT, client.stop()).await.unwrap();
    assert!(!profile_visible(&db));
    assert!(marker(&db).is_none());
}

#[tokio::test]
async fn reconnect_during_stop_drain_keeps_the_new_runtime_armed() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| profile_visible(&db)).await;
    let old = marker(&db).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    accept_owner_hint(&client).await;
    let stopping = client.stop();
    tokio::pin!(stopping);
    timeout(WAIT, async {
        loop {
            tokio::select! {
                () = &mut stopping => panic!("stop certified clean while its negative write was held"),
                _ = tokio::task::yield_now() => {
                    if !client.is_connected().await { break; }
                }
            }
        }
    }).await.unwrap();
    assert_eq!(marker(&db), Some(old.clone()));
    let control = fixture.state.lock().unwrap().returning_control.clone();
    control.hold.store(true, Ordering::SeqCst);
    // Explicit stop pauses account admission; foreground entry must precede rearm.
    let repair = fixture.state.lock().unwrap().profile_control.clone();
    repair.hold.store(true, Ordering::SeqCst);
    let reconnecting = client.start_foreground_sync();
    tokio::pin!(reconnecting);
    // The held Returning handshake proves reconnect owns the dial gate while stop
    // drains the held writer. Releasing both gates forces stop behind that rearm.
    timeout(WAIT, async {
        tokio::select! {
            () = &mut stopping => panic!("stop returned before the held writer joined"),
            result = &mut reconnecting => panic!("reconnect bypassed held Returning handshake: {result:?}"),
            _ = control.entered.notified() => (),
        }
    }).await.unwrap();
    db.execute_batch("ROLLBACK").unwrap();
    control.hold.store(false, Ordering::SeqCst);
    control.released.notify_one();
    timeout(WAIT, async {
        let ((), result) = tokio::join!(&mut stopping, &mut reconnecting);
        result.unwrap();
    })
    .await
    .unwrap();
    review_ready(&client).await;
    let new = marker(&db).expect("old stop disarmed the reconnect interval");
    assert!(old != new, "reconnect did not rearm the runtime");
    assert!(client
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_none());
    timeout(WAIT, client.stop()).await.unwrap();
    repair.released.notify_one();
    assert!(marker(&db).is_none());
}
