//! Final delivery fences, after the earlier asynchronous slot check has passed.
use super::*;
use tinkle_sdk::TinkleError;

async fn active(fixture: &Fixture, path: &Path) -> (Client, Arc<FencedStore>) {
    let client = open(fixture, path);
    let store = FencedStore::new(fixture.store.clone());
    activate_fenced(&client, store.clone()).await;
    assert!(!client.foreground_sync_enabled());
    let db = rusqlite::Connection::open(path).unwrap();
    observer_until(|| db.query_row(
        "SELECT EXISTS(SELECT 1 FROM account_preferences_v1 WHERE principal='user:42' AND slot=12 AND payload IS NOT NULL)",
        [], |r| r.get::<_, bool>(0),
    ).unwrap()).await;
    (client, store)
}

// Dropping the test at any assertion must release the blocking worker too.
struct BlockingHold(Option<std::sync::mpsc::Sender<()>>);
impl Drop for BlockingHold {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

async fn hold_worker() -> (BlockingHold, tokio::task::JoinHandle<()>) {
    let (release, wait) = std::sync::mpsc::channel();
    let (entered, busy) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || {
        entered.send(()).unwrap();
        wait.recv_timeout(WAIT)
            .expect("blocking test gate was not released");
    });
    let hold = BlockingHold(Some(release));
    timeout(WAIT, busy).await.unwrap().unwrap();
    (hold, worker)
}

#[tokio::test]
async fn directory_final_delivery_rechecks_completed_worker_before_disclosure() {
    // Isolate the library's shared read-worker semaphore from parallel tests.
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child.kill_on_drop(true).args([
        "--ignored",
        "--exact",
        "account_state::delivery::directory_final_delivery_child",
        "--nocapture",
    ]);
    let status = timeout(WAIT * 6, child.status()).await.unwrap().unwrap();
    assert!(status.success(), "directory delivery subprocess failed");
}

#[test]
#[ignore = "isolated worker handoff helper for directory_final_delivery_rechecks_completed_worker_before_disclosure"]
fn directory_final_delivery_child() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            for withdraw in [false, true] {
                let fixture = Fixture::new().await;
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("cache.sqlite");
                let (client, store) = Box::pin(active(&fixture, &path)).await;
                let foreign = Storage::open(path.to_str().unwrap()).unwrap();
                let scope: String = rusqlite::Connection::open(&path).unwrap().query_row(
                    "SELECT scope FROM account_preferences_v1 WHERE principal='user:42' AND slot=12",
                    [], |r| r.get(0),
                ).unwrap();
                let key = foreign.directory_fence("user:42", &scope).unwrap();
                let profile = GetUserCompleteResponse {
                    id: PEER, name: Some("Ari".into()), ..Default::default()
                }.encode_to_vec();
                let key = foreign.commit_directory(key, tinkle_sdk_storage::directory::DirectoryChange::Users(vec![
                    tinkle_sdk_storage::directory::DirectoryPeer {
                        id: PEER, basic: Some(profile.clone()), extended: Some(profile),
                    }
                ])).unwrap();
                assert!(matches!(client.local_user_profile(OWNER, PEER).await.unwrap(),
                    LocalUser::Visible { .. }));
                let calls = fixture.state.lock().unwrap().application_calls;
                let snapshots = store.snapshot_calls.load(Ordering::SeqCst);
                *store.snapshot_skip.lock().unwrap() = 1;
                store.snapshot_gate.store(true, Ordering::SeqCst);
                let mut read = Box::pin(client.local_user_profile(OWNER, PEER));
                tokio::select! {
                    _ = &mut read => panic!("directory read escaped final scope validation"),
                    result = timeout(WAIT, store.snapshot_entered.notified()) => result.unwrap(),
                }
                assert_eq!(store.snapshot_calls.load(Ordering::SeqCst) - snapshots, 2);
                store.snapshot_released.notify_one();
                // After namespace delivery: account runtime check, then final directory
                // fence. Force each to yield; drain its worker without polling the reader.
                for _ in 0..2 {
                    let (hold, worker) = hold_worker().await;
                    let pending = futures_util::poll!(&mut read).is_pending();
                    drop(hold);
                    timeout(WAIT, worker).await.unwrap().unwrap();
                    timeout(WAIT, tokio::task::spawn_blocking(|| ())).await.unwrap().unwrap();
                    assert!(pending, "directory worker did not yield at the expected handoff");
                }
                assert_eq!(store.snapshot_calls.load(Ordering::SeqCst) - snapshots, 2);
                if withdraw {
                    foreign.commit_directory(key, tinkle_sdk_storage::directory::DirectoryChange::Withdraw {
                        contacts: true, blocked: false, all_users: true, ids: vec![],
                    }).unwrap();
                }
                // The worker result is already complete. No more await is permitted
                // between consuming it, the final guard and delivery.
                let result = futures_util::poll!(&mut read);
                drop(read);
                client.stop().await;
                if withdraw {
                    assert!(matches!(result, std::task::Poll::Ready(Err(TinkleError::Sync(_)))),
                        "withdrawn directory escaped the completed worker's final delivery guard");
                } else {
                    assert!(matches!(result, std::task::Poll::Ready(Ok(LocalUser::Visible { .. }))),
                        "unchanged directory was not ready after the final worker handoff");
                }
                assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
            }
        });
}

#[tokio::test]
async fn preference_final_delivery_rechecks_the_touched_slot_after_the_last_await() {
    for invalidate in [false, true] {
        let fixture = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = Box::pin(active(&fixture, &path)).await;
        let account = client.account();
        preference_writers::expect(
            &fixture,
            account::RESET_NOTIFICATION_SETTINGS,
            ResetNotificationSettingsRequest {},
            payload(ResetNotificationSettingsResponse {
                settings: (1..=3)
                    .map(|scope| NotificationSetting {
                        scope,
                        enabled: Some(true),
                        preview: Some(true),
                        sound: "bell".into(),
                    })
                    .collect(),
                updates: vec![],
            }),
        );
        account.reset_notification_preferences(OWNER).await.unwrap();
        let before = account
            .local_notification_preference(OWNER, NotificationCategory::Users)
            .await
            .unwrap()
            .unwrap();
        assert!(before.fresh && before.value.preview == Some(true));
        assert!(!client.foreground_sync_enabled());

        let foreign = Storage::open(path.to_str().unwrap()).unwrap();
        let scope: String = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT scope FROM account_preferences_v1 WHERE principal='user:42' AND slot=7",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let snapshot = foreign.preference_snapshot("user:42", &scope).unwrap();
        let calls = fixture.state.lock().unwrap().application_calls;
        let snapshots = store.snapshot_calls.load(Ordering::SeqCst);
        // capture/account_scope, capture/result.check, then local/final scope.check.
        *store.snapshot_skip.lock().unwrap() = 2;
        store.snapshot_gate.store(true, Ordering::SeqCst);
        let mut read =
            Box::pin(account.local_notification_preference(OWNER, NotificationCategory::Users));
        tokio::select! {
            _ = &mut read => panic!("local read escaped the final protected-store await"),
            result = timeout(WAIT, store.snapshot_entered.notified()) => result.unwrap(),
        }
        assert_eq!(store.snapshot_calls.load(Ordering::SeqCst) - snapshots, 3);
        assert_eq!(*store.snapshot_skip.lock().unwrap(), 0);
        foreign.check_preference_slot(&snapshot, 7).unwrap();
        foreign
            .invalidate_preferences(&snapshot, &[if invalidate { 7 } else { 8 }])
            .unwrap();
        assert!(snapshot.entry(7).unwrap().payload().is_some());
        store.snapshot_released.notify_one();
        let result = timeout(WAIT, read).await.unwrap();
        client.stop().await;
        if invalidate {
            assert!(
                matches!(result, Err(TinkleError::Sync(_))),
                "withdrawn snapshot was delivered as a fresh preference"
            );
        } else {
            let row = result.unwrap().unwrap();
            assert!(row.fresh);
            assert!(row.value == before.value);
        }
        assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    }
}
