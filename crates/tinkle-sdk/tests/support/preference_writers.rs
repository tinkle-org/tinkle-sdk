//! Drive the public writers over Returning. Keep retrieval off until the test requests repair.
use super::*;
#[path = "mutation_response.rs"]
mod mutation_response;
use std::collections::VecDeque;
use tinkle_sdk::{NotificationPatch, PrivacyDecision, PrivacyException, TinkleError};
use NotificationCategory::{Channels, Groups, Users};
use PrivacyAudience::{Contacts, Nobody};
use PrivacyTopic::Calls;

#[derive(Default)]
pub(super) struct Script {
    pending: VecDeque<(&'static str, Vec<u8>, HandlerOutcome)>,
}

impl Script {
    pub(super) fn expects(&self, method: &str) -> bool {
        self.pending.front().is_some_and(|step| step.0 == method)
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> HandlerOutcome {
        let (expected, request, reply) = self.pending.pop_front().expect("unexpected write");
        assert_eq!(method, expected);
        assert!(bytes == request, "wrong payload for {method}");
        reply
    }
}

pub(super) fn expect(
    f: &Fixture,
    method: &'static str,
    request: impl Message,
    reply: HandlerOutcome,
) {
    f.state
        .lock()
        .unwrap()
        .account_data
        .writers
        .pending
        .push_back((method, request.encode_to_vec(), reply));
}

fn done(f: &Fixture) {
    let state = f.state.lock().unwrap();
    assert!(state.account_data.writers.pending.is_empty());
}

fn revision(db: &rusqlite::Connection, slot: i64) -> i64 {
    db.query_row(
        "SELECT revision FROM account_preferences_v1 WHERE slot=?1",
        [slot],
        |r| r.get(0),
    )
    .unwrap()
}

async fn reopen(f: &Fixture, path: &Path, store: Arc<FencedStore>) -> Client {
    let db = rusqlite::Connection::open(path).unwrap();
    let before = revision(&db, 12);
    let client = open(f, path);
    client.restore_active_enrollment(store).await.unwrap();
    observer_until(|| revision(&db, 12) > before).await;
    assert!(!client.foreground_sync_enabled());
    client
}

pub(super) async fn seeded(f: &Fixture, path: &Path) -> (Client, Arc<FencedStore>) {
    // Bound nested enrollment/stop fixture futures on the default test-thread stack.
    let (seed, store) = Box::pin(foreground(f, path)).await;
    Box::pin(seed.stop()).await;
    drop(seed);
    (Box::pin(reopen(f, path, store.clone())).await, store)
}

fn patch() -> NotificationPatch {
    NotificationPatch {
        enabled: Some(false),
        preview: None,
        sound: Some(String::new()),
    }
}

fn change() -> UpdateNotificationSettingRequest {
    UpdateNotificationSettingRequest {
        scope: Users as i32,
        enabled: Some(false),
        preview: None,
        sound: Some(String::new()),
    }
}

fn hint(scopes: Vec<i32>) -> Update {
    Update {
        change: Some(update::Change::NotificationSettingsChanged(
            NotificationSettingsChanged { scopes },
        )),
    }
}

fn changed(scopes: Vec<i32>) -> HandlerOutcome {
    payload(UpdateNotificationSettingResponse {
        setting: Some(NotificationSetting {
            scope: Users as i32,
            enabled: Some(false),
            preview: Some(true),
            sound: String::new(),
        }),
        updates: vec![hint(scopes)],
    })
}

fn reset() -> ResetNotificationSettingsResponse {
    ResetNotificationSettingsResponse {
        settings: [Channels, Users, Groups]
            .map(|category| NotificationSetting {
                scope: category as i32,
                enabled: Some(true),
                preview: Some(true),
                sound: String::new(),
            })
            .into(),
        updates: vec![hint(vec![])],
    }
}

fn privacy_request(preserve: bool) -> SetPrivacyRequest {
    SetPrivacyRequest {
        kind: Calls as i32,
        allow_value: Nobody as i32,
        rules: if preserve {
            vec![PrivacyRuleInput {
                target_id: PEER,
                action: PrivacyDecision::Allow as i32,
            }]
        } else {
            vec![]
        },
    }
}

const ALTERNATE_WRITERS: [&str; 11] = [
    contacts::IMPORT_CONTACTS,
    contacts::ADD_CONTACT,
    contacts::DELETE_CONTACTS,
    contacts::DELETE_BY_PHONES,
    contacts::RESET_SAVED,
    contacts::BLOCK,
    contacts::UNBLOCK,
    account::UPDATE_NOTIFICATION_SETTING,
    account::RESET_NOTIFICATION_SETTINGS,
    account::SET_PRIVACY,
    account::SET_CONTENT_SETTING,
];

fn queue_alternate(f: &Fixture, method: &'static str, updates: Vec<Update>, malformed: bool) {
    use mutation_response::{joined, message, scalar};
    let input = ContactInput {
        user_id: Some(PEER),
        first_name: "Edited".into(),
        last_name: None,
        phone: None,
        custom_id: "001".into(),
    };
    let (request, mut wire) = match method {
        contacts::IMPORT_CONTACTS => (
            ImportContactsRequest {
                contacts: vec![input.clone()],
            }
            .encode_to_vec(),
            ImportContactsResponse {
                imported_contacts: vec![ImportedContact {
                    user_id: PEER,
                    custom_id: "001".into(),
                }],
                retry_contacts: vec![],
                updates,
            }
            .encode_to_vec(),
        ),
        contacts::ADD_CONTACT => (
            AddContactRequest {
                contact: Some(input),
            }
            .encode_to_vec(),
            AddContactResponse {
                contact: Some(Contact {
                    user_id: PEER,
                    first_name: "Edited".into(),
                    custom_id: "001".into(),
                    ..Default::default()
                }),
                updates,
            }
            .encode_to_vec(),
        ),
        contacts::DELETE_CONTACTS => (
            DeleteContactsRequest {
                custom_ids: vec!["001".into()],
            }
            .encode_to_vec(),
            DeleteContactsResponse {
                success: true,
                deleted_count: 1,
                failed_custom_ids: vec![],
                updates,
            }
            .encode_to_vec(),
        ),
        contacts::DELETE_BY_PHONES => (
            DeleteByPhonesRequest {
                phones: vec!["+12025550123".into()],
            }
            .encode_to_vec(),
            DeleteByPhonesResponse {
                success: true,
                updates,
            }
            .encode_to_vec(),
        ),
        contacts::RESET_SAVED => (
            vec![],
            ResetSavedResponse {
                success: true,
                updates,
            }
            .encode_to_vec(),
        ),
        contacts::BLOCK | contacts::UNBLOCK => (
            BlockRequest {
                target: Some(Target {
                    kind: Some(target::Kind::UserId(PEER)),
                }),
            }
            .encode_to_vec(),
            BlockResponse {
                blocked: true,
                updates,
            }
            .encode_to_vec(),
        ),
        account::UPDATE_NOTIFICATION_SETTING => (
            change().encode_to_vec(),
            UpdateNotificationSettingResponse {
                setting: Some(NotificationSetting {
                    scope: Users as i32,
                    enabled: Some(false),
                    sound: String::new(),
                    ..Default::default()
                }),
                updates,
            }
            .encode_to_vec(),
        ),
        account::RESET_NOTIFICATION_SETTINGS => (
            vec![],
            ResetNotificationSettingsResponse { updates, ..reset() }.encode_to_vec(),
        ),
        account::SET_PRIVACY => (
            privacy_request(false).encode_to_vec(),
            SetPrivacyResponse {
                setting: Some(PrivacySetting {
                    kind: Calls as i32,
                    allow_value: Nobody as i32,
                    rules: vec![],
                }),
                updates,
            }
            .encode_to_vec(),
        ),
        _ => (
            SetContentSettingRequest {
                scopes: vec![ContentScope::Sensitive as i32],
            }
            .encode_to_vec(),
            SetContentSettingResponse {
                settings: Some(ContentSettings::default()),
                updates,
            }
            .encode_to_vec(),
        ),
    };
    if malformed {
        let duplicate = match method {
            contacts::IMPORT_CONTACTS => message(
                1,
                joined([
                    scalar(1, PEER as u64),
                    scalar(1, PEER as u64),
                    message(2, b"001"),
                ]),
            ),
            contacts::ADD_CONTACT => message(
                1,
                Contact {
                    user_id: PEER,
                    first_name: "Edited".into(),
                    custom_id: "001".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            account::UPDATE_NOTIFICATION_SETTING => message(
                1,
                NotificationSetting {
                    scope: Users as i32,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            account::RESET_NOTIFICATION_SETTINGS => {
                message(1, joined([scalar(1, 1), scalar(1, 1)]))
            }
            account::SET_PRIVACY => message(
                1,
                PrivacySetting {
                    kind: Calls as i32,
                    allow_value: Nobody as i32,
                    rules: vec![],
                }
                .encode_to_vec(),
            ),
            account::SET_CONTENT_SETTING => message(1, []),
            _ => scalar(1, 1),
        };
        wire = joined([duplicate, wire]);
    }
    f.state
        .lock()
        .unwrap()
        .account_data
        .writers
        .pending
        .push_back((method, request, HandlerOutcome::Payload(wire)));
}

async fn alternate_confirmed(client: &Client, method: &str) -> bool {
    let account = client.account();
    match method {
        account::UPDATE_NOTIFICATION_SETTING => account
            .change_notification_preference(OWNER, Users, patch())
            .await
            .is_ok(),
        account::RESET_NOTIFICATION_SETTINGS => {
            account.reset_notification_preferences(OWNER).await.is_ok()
        }
        account::SET_PRIVACY => account
            .change_privacy_preference(OWNER, Calls, Nobody, Some(vec![]))
            .await
            .is_ok(),
        account::SET_CONTENT_SETTING => matches!(
            account
                .change_sensitive_content(OWNER, SensitiveContentPreference::Disabled)
                .await,
            Ok(tinkle_sdk::SensitiveContentOutcome::Confirmed)
        ),
        _ => contact_confirmation(client, method).await,
    }
}

#[tokio::test]
async fn all_alternate_writers_wake_the_real_config_worker_without_replay() {
    let config = tinkle_sdk_schema::methods::helpservice::GET_CONFIG;
    for method in ALTERNATE_WRITERS {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, _) = seeded(&f, &path).await;
        queue_alternate(
            &f,
            method,
            vec![Update {
                change: Some(update::Change::ConfigurationChanged(
                    ConfigurationChanged::default(),
                )),
            }],
            false,
        );
        let mut command = Box::pin(alternate_confirmed(&client, method));
        let write = dispatched(&f, method, &mut command).await;
        client.start_foreground_sync().await.unwrap();
        timeout(WAIT, async {
            loop {
                if client
                    .cloud_config(OWNER)
                    .await
                    .unwrap()
                    .is_some_and(|c| c.fresh)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let before = f.state.lock().unwrap().account_data.config_reads;
        let read = arm(&f, config);
        write.released.notify_one();
        assert!(timeout(WAIT, command).await.unwrap(), "{method}");
        timeout(WAIT, read.entered.notified())
            .await
            .expect("reply did not wake config worker");
        assert!(!client.cloud_config(OWNER).await.unwrap().unwrap().fresh);
        assert_eq!(
            f.state.lock().unwrap().account_data.config_reads,
            before + 1
        );
        read.released.notify_one();
        client.stop().await;
        assert_once(&f, method);
        done(&f);
    }
}

#[tokio::test]
async fn malformed_alternate_receipts_cannot_hide_setting_withdrawals() {
    for method in ALTERNATE_WRITERS {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        queue_alternate(&f, method, vec![hint(vec![Groups as i32])], true);
        f.state.lock().unwrap().account_data.tracked = Some((method, 0));
        assert!(
            !Box::pin(alternate_confirmed(&client, method)).await,
            "malformed receipt confirmed: {method}"
        );
        assert!(
            stable_snapshot(|| async {
                client
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await
            })
            .await
            .unwrap()
            .is_none(),
            "negative sibling not withdrawn before return: {method}"
        );
        client.stop().await;
        drop(client);
        let reader = reopen(&f, &path, store).await;
        assert!(
            stable_snapshot(|| async {
                reader
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await
            })
            .await
            .unwrap()
            .is_none(),
            "lost negative sibling: {method}"
        );
        reader.stop().await;
        assert_once(&f, method);
        done(&f);
    }
}

fn runtime_armed(db: &rusqlite::Connection) -> bool {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM account_runtime_v1 WHERE principal='user:42')",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn non_session_calls(f: &Fixture) -> usize {
    let state = f.state.lock().unwrap();
    state.application_calls - state.session_calls.len()
}

#[tokio::test]
async fn every_alternate_writer_retains_failed_sibling_negatives_without_retrieval() {
    for method in ALTERNATE_WRITERS {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        let db = rusqlite::Connection::open(&path).unwrap();
        let slot = if method == account::RESET_NOTIFICATION_SETTINGS {
            Calls as i64
        } else {
            8
        };
        let negative = if slot == 8 {
            hint(vec![Groups as i32])
        } else {
            Update {
                change: Some(update::Change::PrivacyChanged(PrivacyChanged {
                    kind: Calls as i32,
                })),
            }
        };
        let daily = client
            .watch_publication_invalidation(OWNER, tinkle_sdk::publications::Kind::Daily, 8)
            .unwrap();
        queue_alternate(
            &f,
            method,
            vec![
                negative,
                Update {
                    change: Some(update::Change::DailyRemoved(DailyRemoved {
                        daily_id: 8,
                        revision: 1,
                    })),
                },
            ],
            false,
        );
        let mut command = Box::pin(alternate_confirmed(&client, method));
        let write = dispatched(&f, method, &mut command).await;
        let calls = f.state.lock().unwrap().application_calls;
        db.execute_batch(&format!("CREATE TRIGGER fail_sibling BEFORE UPDATE OF payload ON account_preferences_v1 WHEN NEW.slot={slot} AND NEW.payload IS NULL BEGIN SELECT RAISE(ABORT,'negative failure'); END;")).unwrap();
        write.released.notify_one();
        let _ = timeout(WAIT, command).await.unwrap();
        timeout(WAIT, daily)
            .await
            .expect("negative SQL failure suppressed general sibling");
        let blocked = if slot == 8 {
            client
                .account()
                .local_notification_preference(OWNER, Groups)
                .await
                .map(|r| r.is_none())
        } else {
            client
                .account()
                .local_privacy_preference(OWNER, Calls)
                .await
                .map(|r| r.is_none())
        };
        assert!(
            matches!(blocked, Err(TinkleError::CursorStore(_))),
            "{method}: accepted negative no longer owns its read barrier"
        );
        assert!(runtime_armed(&db));
        assert_eq!(f.state.lock().unwrap().application_calls, calls);
        db.execute_batch("DROP TRIGGER fail_sibling").unwrap();
        if slot == 8 {
            assert!(stable_snapshot(|| async {
                client
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await
            })
            .await
            .unwrap()
            .is_none());
        } else {
            assert!(stable_snapshot(|| async {
                client
                    .account()
                    .local_privacy_preference(OWNER, Calls)
                    .await
            })
            .await
            .unwrap()
            .is_none());
        }
        assert_eq!(
            f.state.lock().unwrap().application_calls,
            calls,
            "local retry retrieved {method}"
        );
        client.stop().await;
        drop(client);
        let reader = reopen(&f, &path, store).await;
        if slot == 8 {
            assert!(stable_snapshot(|| async {
                reader
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await
            })
            .await
            .unwrap()
            .is_none());
        } else {
            assert!(stable_snapshot(|| async {
                reader
                    .account()
                    .local_privacy_preference(OWNER, Calls)
                    .await
            })
            .await
            .unwrap()
            .is_none());
        }
        reader.stop().await;
        assert_once(&f, method);
        done(&f);
    }
}

#[tokio::test]
async fn malformed_content_keeps_independent_settings_and_general_negatives_when_directory_fails() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = seeded(&f, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let daily = client
        .watch_publication_invalidation(OWNER, tinkle_sdk::publications::Kind::Daily, 8)
        .unwrap();
    queue_alternate(
        &f,
        account::SET_CONTENT_SETTING,
        vec![hint(vec![Groups as i32])],
        true,
    );
    let mut command = Box::pin(alternate_confirmed(&client, account::SET_CONTENT_SETTING));
    let write = dispatched(&f, account::SET_CONTENT_SETTING, &mut command).await;
    let calls = non_session_calls(&f);
    db.execute_batch("CREATE TRIGGER fail_directory BEFORE UPDATE ON directory_v1 BEGIN SELECT RAISE(ABORT,'directory negative failure'); END;").unwrap();
    write.released.notify_one();
    assert!(!timeout(WAIT, command).await.unwrap());
    timeout(WAIT, daily)
        .await
        .expect("directory failure suppressed general reconciliation");
    let present: bool = db
        .query_row(
            "SELECT payload IS NOT NULL FROM account_preferences_v1 WHERE slot=8",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        !present,
        "directory failure suppressed the independent preference withdrawal"
    );
    let withdrawn = revision(&db, 8);
    assert!(matches!(
        client
            .account()
            .local_notification_preference(OWNER, Groups)
            .await,
        Err(TinkleError::CursorStore(_))
    ));
    db.execute_batch("DROP TRIGGER fail_directory").unwrap();
    assert!(stable_snapshot(|| async {
        client
            .account()
            .local_notification_preference(OWNER, Groups)
            .await
    })
    .await
    .unwrap()
    .is_none());
    assert_eq!(
        revision(&db, 8),
        withdrawn,
        "retry repeated a settled preference withdrawal"
    );
    assert_eq!(non_session_calls(&f), calls);
    client.stop().await;
    assert_once(&f, account::SET_CONTENT_SETTING);
}

#[tokio::test]
async fn cancelled_negative_wait_retains_enrollment_work_and_marker_without_rpc_retry() {
    for stop_with_fault in [false, true] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        let db = rusqlite::Connection::open(&path).unwrap();
        queue_alternate(
            &f,
            contacts::RESET_SAVED,
            vec![hint(vec![Groups as i32])],
            false,
        );
        let mut command = Box::pin(client.clear_saved_contacts(OWNER));
        let write = dispatched(&f, contacts::RESET_SAVED, &mut command).await;
        let calls = f.state.lock().unwrap().application_calls;
        if stop_with_fault {
            db.execute_batch("CREATE TRIGGER fail_cancelled BEFORE UPDATE OF payload ON account_preferences_v1 WHEN NEW.slot=8 AND NEW.payload IS NULL BEGIN SELECT RAISE(ABORT,'cancelled negative failure'); END;").unwrap();
        }
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        store.snapshot_gate.store(true, Ordering::SeqCst);
        write.released.notify_one();
        tokio::select! {
            _ = &mut command => panic!("command escaped held negative wait"),
            result = timeout(WAIT, store.snapshot_entered.notified()) => result.unwrap(),
        }
        drop(command);
        store.snapshot_released.notify_one();
        assert!(runtime_armed(&db));
        db.execute_batch("ROLLBACK").unwrap();
        if stop_with_fault {
            assert!(matches!(
                client
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await,
                Err(TinkleError::CursorStore(_))
            ));
        } else {
            assert!(timeout(
                WAIT,
                stable_snapshot(|| async {
                    client
                        .account()
                        .local_notification_preference(OWNER, Groups)
                        .await
                })
            )
            .await
            .unwrap()
            .unwrap()
            .is_none());
        }
        assert_eq!(f.state.lock().unwrap().application_calls, calls);
        client.stop().await;
        assert_eq!(runtime_armed(&db), stop_with_fault);
        drop(client);
        if stop_with_fault {
            db.execute_batch("DROP TRIGGER fail_cancelled").unwrap();
        }
        let reader = reopen(&f, &path, store).await;
        assert!(stable_snapshot(|| async {
            reader
                .account()
                .local_notification_preference(OWNER, Groups)
                .await
        })
        .await
        .unwrap()
        .is_none());
        reader.stop().await;
        assert_once(&f, contacts::RESET_SAVED);
    }
}

#[tokio::test]
async fn self_profile_negative_failure_cannot_certify_clean_stop_or_expose_owner() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (seed, store) = Box::pin(foreground(&f, &path)).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM self_profile_v1 WHERE phone IS NOT NULL)",
            [],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    })
    .await;
    seed.stop().await;
    drop(seed);
    let client = reopen(&f, &path, store.clone()).await;
    assert!(client
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_some());
    queue_alternate(
        &f,
        contacts::RESET_SAVED,
        vec![
            hint(vec![Groups as i32]),
            Update {
                change: Some(update::Change::UserChanged(UserChanged { user_id: OWNER })),
            },
        ],
        false,
    );
    let mut command = Box::pin(client.clear_saved_contacts(OWNER));
    let write = dispatched(&f, contacts::RESET_SAVED, &mut command).await;
    db.execute_batch("CREATE TRIGGER fail_owner_negative BEFORE UPDATE OF phone ON self_profile_v1 WHEN NEW.phone IS NULL BEGIN SELECT RAISE(ABORT,'owner negative failure'); END;").unwrap();
    write.released.notify_one();
    assert_eq!(
        timeout(WAIT, command).await.unwrap().unwrap(),
        tinkle_sdk::contact_reads::SavedContactsOutcome::Unconfirmed
    );
    assert!(matches!(
        client.account().local_self_profile().await,
        Err(TinkleError::CursorStore(_))
    ));
    assert!(stable_snapshot(|| async {
        client
            .account()
            .local_notification_preference(OWNER, Groups)
            .await
    })
    .await
    .unwrap()
    .is_none());
    client.stop().await;
    assert!(runtime_armed(&db));
    drop(client);
    db.execute_batch("DROP TRIGGER fail_owner_negative")
        .unwrap();
    let reader = reopen(&f, &path, store).await;
    assert!(reader
        .account()
        .local_self_profile()
        .await
        .unwrap()
        .is_none());
    reader.stop().await;
    assert_once(&f, contacts::RESET_SAVED);
}

#[tokio::test]
async fn patch_preserves_omission_and_withdraws_only_the_sibling_across_reopen() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = seeded(&f, &path).await;
    let account = client.account();
    expect(
        &f,
        account::UPDATE_NOTIFICATION_SETTING,
        change(),
        changed(vec![Users as i32, Groups as i32]),
    );
    let receipt = account
        .change_notification_preference(OWNER, Users, patch())
        .await
        .unwrap();
    assert_eq!(receipt.enabled, Some(false));
    assert_eq!(receipt.preview, Some(true));
    assert!(receipt.sound.is_empty());
    client.stop().await;
    drop(client);
    let reader = reopen(&f, &path, store).await;
    let account = reader.account();
    let users = account
        .local_notification_preference(OWNER, Users)
        .await
        .unwrap()
        .unwrap();
    assert!(!users.fresh && users.value == receipt);
    assert!(account
        .local_notification_preference(OWNER, Groups)
        .await
        .unwrap()
        .is_none());
    assert!(account
        .local_notification_preference(OWNER, Channels)
        .await
        .unwrap()
        .is_some());
    reader.stop().await;
    done(&f);
}

#[tokio::test]
async fn reset_commits_all_categories_and_rejects_partial_defaults() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = seeded(&f, &path).await;
    let account = client.account();
    expect(
        &f,
        account::RESET_NOTIFICATION_SETTINGS,
        ResetNotificationSettingsRequest {},
        payload(reset()),
    );
    account.reset_notification_preferences(OWNER).await.unwrap();
    for category in [Users, Groups, Channels] {
        let row = account
            .local_notification_preference(OWNER, category)
            .await
            .unwrap()
            .unwrap();
        assert!(row.fresh && row.value.category == category);
        assert_eq!(row.value.enabled, Some(true));
        assert_eq!(row.value.preview, Some(true));
        assert!(row.value.sound.is_empty());
    }
    let mut partial = reset();
    partial.settings.pop();
    expect(
        &f,
        account::RESET_NOTIFICATION_SETTINGS,
        ResetNotificationSettingsRequest {},
        payload(partial),
    );
    assert!(matches!(
        account.reset_notification_preferences(OWNER).await,
        Err(TinkleError::Codec(_))
    ));
    client.stop().await;
    drop(client);
    repair_notifications(&f, &path, store).await;
}

#[tokio::test]
async fn privacy_preserves_fresh_rules_and_explicit_empty_clears_without_preflight() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = seeded(&f, &path).await;
    let account = client.account();
    let mut setting = PrivacySetting {
        kind: Calls as i32,
        allow_value: Contacts as i32,
        rules: vec![PrivacyRule {
            target_id: PEER,
            action: PrivacyDecision::Allow as i32,
        }],
    };
    expect(
        &f,
        account::GET_PRIVACY,
        GetPrivacyRequest { kind: Calls as i32 },
        payload(GetPrivacyResponse {
            setting: Some(setting.clone()),
        }),
    );
    setting.allow_value = Nobody as i32;
    let before = f.state.lock().unwrap().application_calls;
    for preserve in [true, false] {
        if !preserve {
            setting.rules.clear();
        }
        expect(
            &f,
            account::SET_PRIVACY,
            privacy_request(preserve),
            payload(SetPrivacyResponse {
                setting: Some(setting.clone()),
                updates: vec![Update {
                    change: Some(update::Change::PrivacyChanged(PrivacyChanged {
                        kind: Calls as i32,
                    })),
                }],
            }),
        );
        let receipt = account
            .change_privacy_preference(OWNER, Calls, Nobody, (!preserve).then(Vec::new))
            .await
            .unwrap();
        assert_eq!(receipt.audience, Nobody);
        if preserve {
            assert!(
                receipt.exceptions
                    == [PrivacyException {
                        user_id: PEER,
                        decision: PrivacyDecision::Allow
                    }]
            );
        } else {
            assert!(receipt.exceptions.is_empty());
        }
        let row = account
            .local_privacy_preference(OWNER, Calls)
            .await
            .unwrap()
            .unwrap();
        assert!(row.fresh && row.value == receipt);
    }
    assert_eq!(f.state.lock().unwrap().application_calls, before + 3);
    client.stop().await;
    done(&f);
}

// Hold the authoritative read so neither startup nor the command can conceal a partial write.
async fn repair_notifications(f: &Fixture, path: &Path, store: Arc<FencedStore>) {
    let reader = reopen(f, path, store).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let gate = arm(f, account::GET_NOTIFICATION_SETTINGS);
    for category in [Users, Groups, Channels] {
        assert!(reader
            .account()
            .local_notification_preference(OWNER, category)
            .await
            .unwrap()
            .is_none());
    }
    reader.start_foreground_sync().await.unwrap();
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    assert_eq!(coverage(&db).1, 9);
    gate.released.notify_one();
    wait_repaired(&db).await;
    for category in [Users, Groups, Channels] {
        let account = reader.account();
        let row = stable_snapshot(|| account.local_notification_preference(OWNER, category))
            .await
            .unwrap()
            .unwrap();
        assert!(row.fresh && row.value.category == category);
        assert_eq!(row.value.sound, "bell");
    }
    reader.stop().await;
    done(f);
}

// A reopened cache already contains the other stale slots. Wait for their new
// generation too, so an unrelated bootstrap commit cannot race the local read.
async fn wait_repaired(db: &rusqlite::Connection) {
    timeout(WAIT, async {
        while db
            .query_row(
                "SELECT count(*) FROM account_preferences_v1 WHERE slot < 12 AND generation =
                 (SELECT substr(generation,1,32) FROM account_preferences_v1 WHERE slot = 12)",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            != 11
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("all preferences committed for this connection");
}

#[tokio::test]
async fn cancelled_reset_leaves_only_a_durable_read_and_excludes_overlap() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = seeded(&f, &path).await;
    let account = client.account();
    expect(
        &f,
        account::RESET_NOTIFICATION_SETTINGS,
        ResetNotificationSettingsRequest {},
        payload(reset()),
    );
    let mut command = Box::pin(account.reset_notification_preferences(OWNER));
    let gate = dispatched(&f, account::RESET_NOTIFICATION_SETTINGS, &mut command).await;
    assert_eq!(
        coverage(&rusqlite::Connection::open(&path).unwrap()),
        (1, 9)
    );
    assert!(matches!(
        account
            .change_notification_preference(OWNER, Users, patch())
            .await,
        Err(TinkleError::Sync(_))
    ));
    drop(command);
    gate.released.notify_one();
    client.stop().await;
    drop(client);
    repair_notifications(&f, &path, store).await;
    assert_once(&f, account::RESET_NOTIFICATION_SETTINGS);
}

#[tokio::test]
async fn cancelled_single_slot_writes_reopen_unknown_and_repair_only_by_read() {
    use SensitiveContentPreference::{Disabled, Enabled};
    for (method, alternate) in [
        (account::UPDATE_NOTIFICATION_SETTING, false),
        (account::SET_PRIVACY, false),
        (account::SET_PRIVACY, true),
        (account::SET_CONTENT_SETTING, false),
        (account::SET_CONTENT_SETTING, true),
    ] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        let account = client.account();
        let (slot, read) = match method {
            account::UPDATE_NOTIFICATION_SETTING => {
                expect(
                    &f,
                    method,
                    change(),
                    changed(vec![Users as i32, Groups as i32]),
                );
                (7, account::GET_NOTIFICATION_SETTINGS)
            }
            account::SET_PRIVACY => {
                // Preserve exceptions: the held request must be the SET, not its GET.
                expect(
                    &f,
                    method,
                    privacy_request(false),
                    payload(SetPrivacyResponse {
                        setting: Some(PrivacySetting {
                            kind: Calls as i32,
                            allow_value: Nobody as i32,
                            rules: vec![],
                        }),
                        updates: vec![hint(vec![Groups as i32])],
                    }),
                );
                (Calls as i64, account::GET_PRIVACY)
            }
            _ => {
                expect(
                    &f,
                    method,
                    SetContentSettingRequest {
                        scopes: vec![ContentScope::Sensitive as i32],
                    },
                    payload(SetContentSettingResponse {
                        settings: Some(ContentSettings::default()),
                        updates: vec![hint(vec![Groups as i32])],
                    }),
                );
                (10, account::GET_CONTENT_SETTINGS)
            }
        };
        let db = rusqlite::Connection::open(&path).unwrap();
        let visible = || {
            db.query_row(
            "SELECT payload IS NOT NULL FROM account_preferences_v1 WHERE principal='user:42' AND slot=?1",
            [slot], |r| r.get::<_, bool>(0),
        ).unwrap()
        };
        assert!(visible());
        let mut command = Box::pin(async {
            match method {
                account::UPDATE_NOTIFICATION_SETTING => {
                    Box::pin(account.change_notification_preference(OWNER, Users, patch()))
                        .await
                        .map(drop)
                }
                account::SET_PRIVACY => Box::pin(account.change_privacy_preference(
                    OWNER,
                    Calls,
                    Nobody,
                    (!alternate).then(Vec::new),
                ))
                .await
                .map(drop),
                account::SET_CONTENT_SETTING if alternate => {
                    Box::pin(account.set_sensitive_content(OWNER, Disabled))
                        .await
                        .map(drop)
                }
                _ => Box::pin(account.change_sensitive_content(OWNER, Disabled))
                    .await
                    .map(drop),
            }
        });
        let gate = dispatched(&f, method, &mut command).await;
        done(&f);
        assert!(!visible());
        assert!(matches!(
            account.reset_notification_preferences(OWNER).await,
            Err(TinkleError::Sync(_))
        ));
        drop(command);
        gate.released.notify_one();
        client.stop().await;
        drop(client);
        let reader = reopen(&f, &path, store).await;
        assert!(!visible());
        assert_eq!(coverage(&db), (1, 11), "late sibling applied: {method}");
        let gate = arm(&f, read);
        reader.start_foreground_sync().await.unwrap();
        timeout(WAIT, gate.entered.notified()).await.unwrap();
        assert!(!visible());
        gate.released.notify_one();
        wait_repaired(&db).await;
        let account = reader.account();
        match method {
            account::UPDATE_NOTIFICATION_SETTING => {
                let row = stable_snapshot(|| account.local_notification_preference(OWNER, Users))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(row.fresh && row.value.enabled == Some(true));
            }
            account::SET_PRIVACY => {
                let row = stable_snapshot(|| account.local_privacy_preference(OWNER, Calls))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(row.fresh && row.value.audience == Contacts);
            }
            _ => {
                let row = stable_snapshot(|| account.local_sensitive_content(OWNER))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(row.fresh && row.value == Enabled);
            }
        }
        reader.stop().await;
        assert_once(&f, method);
    }
}

#[tokio::test]
async fn protected_namespace_replacement_fences_all_preference_replies() {
    for method in [
        account::UPDATE_NOTIFICATION_SETTING,
        account::RESET_NOTIFICATION_SETTINGS,
        account::SET_PRIVACY,
        account::SET_CONTENT_SETTING,
    ] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        match method {
            account::UPDATE_NOTIFICATION_SETTING => {
                expect(&f, method, change(), changed(vec![Users as i32]))
            }
            account::RESET_NOTIFICATION_SETTINGS => expect(
                &f,
                method,
                ResetNotificationSettingsRequest {},
                payload(reset()),
            ),
            account::SET_PRIVACY => expect(
                &f,
                method,
                privacy_request(false),
                payload(SetPrivacyResponse {
                    setting: Some(PrivacySetting {
                        kind: Calls as i32,
                        allow_value: Nobody as i32,
                        rules: vec![],
                    }),
                    updates: vec![],
                }),
            ),
            _ => expect(
                &f,
                method,
                SetContentSettingRequest {
                    scopes: vec![ContentScope::Sensitive as i32],
                },
                payload(SetContentSettingResponse {
                    settings: Some(ContentSettings::default()),
                    updates: vec![],
                }),
            ),
        }
        let account = client.account();
        let mut command = Box::pin(async {
            match method {
                account::UPDATE_NOTIFICATION_SETTING => {
                    Box::pin(account.change_notification_preference(OWNER, Users, patch()))
                        .await
                        .map(|_| None)
                }
                account::RESET_NOTIFICATION_SETTINGS => {
                    Box::pin(account.reset_notification_preferences(OWNER))
                        .await
                        .map(|_| None)
                }
                account::SET_PRIVACY => {
                    Box::pin(account.change_privacy_preference(OWNER, Calls, Nobody, Some(vec![])))
                        .await
                        .map(|_| None)
                }
                _ => Box::pin(
                    account.set_sensitive_content(OWNER, SensitiveContentPreference::Disabled),
                )
                .await
                .map(Some),
            }
        });
        let gate = dispatched(&f, method, &mut command).await;
        store.reset_namespace().await;
        gate.released.notify_one();
        assert!(
            matches!(
                timeout(WAIT, command).await.unwrap(),
                Err(_)
                    | Ok(Some(tinkle_sdk::SensitiveContentOutcome::Unconfirmed {
                        observed: None
                    }))
            ),
            "late reply: {method}"
        );
        assert!(account
            .local_notification_preference(OWNER, Users)
            .await
            .is_err());
        client.stop().await;
        assert_once(&f, method);
        done(&f);
    }
}

#[tokio::test]
async fn contact_and_content_replies_withdraw_duplicate_setting_siblings_once() {
    for method in [contacts::RESET_SAVED, account::SET_CONTENT_SETTING] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        let db = rusqlite::Connection::open(&path).unwrap();
        let before = (1..=12).map(|slot| revision(&db, slot)).max().unwrap();
        let updates = vec![hint(vec![2]), hint(vec![2])];
        if method == contacts::RESET_SAVED {
            expect(
                &f,
                method,
                ResetSavedRequest {},
                payload(ResetSavedResponse {
                    success: true,
                    updates,
                }),
            );
            assert_eq!(
                client.clear_saved_contacts(OWNER).await.unwrap(),
                tinkle_sdk::contact_reads::SavedContactsOutcome::Confirmed
            );
        } else {
            expect(
                &f,
                method,
                SetContentSettingRequest {
                    scopes: vec![ContentScope::Sensitive as i32],
                },
                payload(SetContentSettingResponse {
                    settings: Some(ContentSettings::default()),
                    updates,
                }),
            );
            assert_eq!(
                client
                    .account()
                    .change_sensitive_content(OWNER, SensitiveContentPreference::Disabled)
                    .await
                    .unwrap(),
                tinkle_sdk::SensitiveContentOutcome::Confirmed
            );
        }
        client.stop().await;
        drop(client);
        let reader = reopen(&f, &path, store).await;
        assert!(
            stable_snapshot(|| async {
                reader
                    .account()
                    .local_notification_preference(OWNER, Groups)
                    .await
            })
            .await
            .unwrap()
            .is_none(),
            "{method} discarded sibling"
        );
        assert_eq!(
            revision(&db, 8),
            before
                + if method == contacts::RESET_SAVED {
                    1
                } else {
                    2
                }
        );
        assert_eq!(coverage(&db).1, 11);
        reader.start_foreground_sync().await.unwrap();
        wait_repaired(&db).await;
        reader.stop().await;
        done(&f);
    }
}

#[tokio::test]
async fn preference_replies_do_not_lose_directory_withdrawals() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = seeded(&f, &path).await;
    let mut reply = reset();
    reply.updates.push(Update {
        change: Some(update::Change::ContactsChanged(ContactsChanged {})),
    });
    expect(
        &f,
        account::RESET_NOTIFICATION_SETTINGS,
        ResetNotificationSettingsRequest {},
        payload(reply),
    );
    client
        .account()
        .reset_notification_preferences(OWNER)
        .await
        .unwrap();
    client.stop().await;
    drop(client);
    let reader = reopen(&f, &path, store).await;
    assert!(
        stable_snapshot(|| reader.local_contacts(OWNER, String::new(), 0, 10))
            .await
            .unwrap()
            .is_none()
    );
    assert!(stable_snapshot(|| async {
        reader
            .account()
            .local_notification_preference(OWNER, Users)
            .await
    })
    .await
    .unwrap()
    .is_some());
    reader.stop().await;
    done(&f);
}

#[tokio::test]
async fn stale_patch_loses_to_second_miss_but_duplicate_sibling_is_withdrawn_once() {
    for method in [account::UPDATE_NOTIFICATION_SETTING, account::SET_PRIVACY] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, _) = seeded(&f, &path).await;
        let db = rusqlite::Connection::open(&path).unwrap();
        let slot = if method == account::SET_PRIVACY {
            Calls as i64
        } else {
            7
        };
        if method == account::SET_PRIVACY {
            expect(
                &f,
                method,
                privacy_request(false),
                payload(SetPrivacyResponse {
                    setting: Some(PrivacySetting {
                        kind: Calls as i32,
                        allow_value: Nobody as i32,
                        rules: vec![],
                    }),
                    updates: vec![hint(vec![2, 2]), hint(vec![2])],
                }),
            );
        } else {
            expect(
                &f,
                method,
                change(),
                payload(UpdateNotificationSettingResponse {
                    setting: Some(NotificationSetting {
                        scope: Users as i32,
                        enabled: Some(false),
                        ..Default::default()
                    }),
                    updates: vec![hint(vec![2, 2]), hint(vec![1]), hint(vec![2])],
                }),
            );
        }
        let account = client.account();
        let mut command = Box::pin(async {
            if method == account::SET_PRIVACY {
                Box::pin(account.change_privacy_preference(OWNER, Calls, Nobody, Some(vec![])))
                    .await
                    .map(drop)
            } else {
                Box::pin(account.change_notification_preference(OWNER, Users, patch()))
                    .await
                    .map(drop)
            }
        });
        let gate = dispatched(&f, method, &mut command).await;
        let before = revision(&db, slot);
        if method == account::SET_PRIVACY {
            send_hint(&f, "PrivacyChanged", PrivacyChanged { kind: Calls as i32 }).await;
        } else {
            send_hint(
                &f,
                "NotificationSettingsChanged",
                NotificationSettingsChanged { scopes: vec![1] },
            )
            .await;
        }
        observer_until(|| revision(&db, slot) > before).await;
        let withdrawn = revision(&db, slot);
        gate.released.notify_one();
        assert!(matches!(command.await, Err(TinkleError::Sync(_))));
        assert_eq!(revision(&db, slot), withdrawn);
        assert_eq!(revision(&db, 8), withdrawn + 1);
        if method == account::SET_PRIVACY {
            assert!(
                stable_snapshot(|| account.local_privacy_preference(OWNER, Calls))
                    .await
                    .unwrap()
                    .is_none()
            );
        } else {
            assert!(
                stable_snapshot(|| account.local_notification_preference(OWNER, Users))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            stable_snapshot(|| account.local_notification_preference(OWNER, Groups))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(coverage(&db), (1, 10));
        client.start_foreground_sync().await.unwrap();
        wait_repaired(&db).await;
        client.stop().await;
        assert_once(&f, method);
    }
}

#[tokio::test]
async fn patch_with_unusable_scope_hint_requires_complete_read_after_reopen() {
    for scopes in [vec![], vec![99], vec![1; 33]] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        expect(
            &f,
            account::UPDATE_NOTIFICATION_SETTING,
            change(),
            changed(scopes),
        );
        let receipt = client
            .account()
            .change_notification_preference(OWNER, Users, patch())
            .await
            .unwrap();
        assert_eq!(receipt.enabled, Some(false));
        client.stop().await;
        drop(client);
        repair_notifications(&f, &path, store).await;
    }
}

#[tokio::test]
async fn wrong_patch_and_contradictory_privacy_leave_durable_misses_then_repair() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = seeded(&f, &path).await;
    let account = client.account();
    expect(
        &f,
        account::UPDATE_NOTIFICATION_SETTING,
        change(),
        payload(UpdateNotificationSettingResponse {
            setting: Some(NotificationSetting {
                scope: Users as i32,
                enabled: Some(true),
                ..Default::default()
            }),
            updates: vec![hint(vec![Groups as i32])],
        }),
    );
    assert!(matches!(
        account
            .change_notification_preference(OWNER, Users, patch())
            .await,
        Err(TinkleError::Codec(_))
    ));
    expect(
        &f,
        account::SET_PRIVACY,
        privacy_request(false),
        payload(SetPrivacyResponse {
            setting: Some(PrivacySetting {
                kind: Calls as i32,
                allow_value: Contacts as i32,
                rules: vec![],
            }),
            updates: vec![],
        }),
    );
    assert!(matches!(
        account
            .change_privacy_preference(OWNER, Calls, Nobody, Some(vec![]))
            .await,
        Err(TinkleError::Codec(_))
    ));
    client.stop().await;
    drop(client);
    let reader = reopen(&f, &path, store).await;
    let account = reader.account();
    assert!(
        stable_snapshot(|| account.local_privacy_preference(OWNER, Calls))
            .await
            .unwrap()
            .is_none()
    );
    for category in [Users, Groups] {
        assert!(
            stable_snapshot(|| account.local_notification_preference(OWNER, category))
                .await
                .unwrap()
                .is_none()
        );
    }
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(coverage(&db), (1, 9));
    f.state.lock().unwrap().account_data.private_calls = true;
    reader.start_foreground_sync().await.unwrap();
    wait_repaired(&db).await;
    let calls = stable_snapshot(|| account.local_privacy_preference(OWNER, Calls))
        .await
        .unwrap()
        .unwrap();
    assert!(calls.fresh && calls.value.audience == Nobody);
    let users = stable_snapshot(|| account.local_notification_preference(OWNER, Users))
        .await
        .unwrap()
        .unwrap();
    assert!(users.fresh && users.value.enabled == Some(true));
    reader.stop().await;
    done(&f);
}

#[tokio::test]
async fn denied_preflight_withdraws_old_rules_and_never_dispatches_set() {
    let mut f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    // Seed a real exception without waiting for directory or session-summary commits.
    let seed = open(&f, &path);
    let store = FencedStore::new(f.store.clone());
    activate_fenced(&seed, store.clone()).await;
    let rule = PrivacyException {
        user_id: PEER,
        decision: PrivacyDecision::Allow,
    };
    expect(
        &f,
        account::SET_PRIVACY,
        SetPrivacyRequest {
            allow_value: Contacts as i32,
            ..privacy_request(true)
        },
        payload(SetPrivacyResponse {
            setting: Some(PrivacySetting {
                kind: Calls as i32,
                allow_value: Contacts as i32,
                rules: vec![PrivacyRule {
                    target_id: PEER,
                    action: PrivacyDecision::Allow as i32,
                }],
            }),
            updates: vec![],
        }),
    );
    let prior = seed
        .account()
        .change_privacy_preference(OWNER, Calls, Contacts, Some(vec![rule.clone()]))
        .await
        .unwrap();
    assert!(prior.audience == Contacts && prior.exceptions == [rule]);
    seed.stop().await;
    drop(seed);
    let client = open(&f, &path);
    client
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&client).await;
    assert!(!client.foreground_sync_enabled());
    done(&f);
    let db = rusqlite::Connection::open(&path).unwrap();
    let has_rules = || {
        db.query_row(
            "SELECT payload IS NOT NULL FROM account_preferences_v1
             WHERE principal='user:42' AND slot=?1",
            [Calls as i64],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(has_rules());
    expect(
        &f,
        account::GET_PRIVACY,
        GetPrivacyRequest { kind: Calls as i32 },
        HandlerOutcome::error(ErrorCode::PermissionDenied, "private diagnostic"),
    );
    let error = client
        .account()
        .change_privacy_preference(OWNER, Calls, Nobody, None)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), ErrorCode::PermissionDenied);
    assert!(!error.to_string().contains("private diagnostic"));
    assert!(!has_rules());
    drop(db);
    client.stop().await;
    drop(client);
    // No Returning connection or repair can account for the missing rules.
    f.task.abort();
    let _ = (&mut f.task).await;
    let reader = open(&f, &path);
    reader.restore_active_enrollment(store).await.unwrap();
    assert!(!reader.is_connected().await);
    assert!(!reader.foreground_sync_enabled());
    assert!(reader
        .account()
        .local_privacy_preference(OWNER, Calls)
        .await
        .unwrap()
        .is_none());
    reader.stop().await;
    done(&f);
}

#[tokio::test]
async fn newer_privacy_hint_during_preservation_prevents_stale_set() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = seeded(&f, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let gate = arm(&f, account::GET_PRIVACY);
    let account = client.account();
    let mut command = Box::pin(account.change_privacy_preference(OWNER, Calls, Nobody, None));
    tokio::select! {
        _ = &mut command => panic!("preflight completed before receipt"),
        result = timeout(WAIT, gate.entered.notified()) => result.unwrap(),
    }
    let slot = Calls as i64;
    let before = revision(&db, slot);
    send_hint(&f, "PrivacyChanged", PrivacyChanged { kind: Calls as i32 }).await;
    observer_until(|| revision(&db, slot) > before).await;
    gate.released.notify_one();
    assert!(matches!(command.await, Err(TinkleError::CursorStore(_))));
    assert_eq!(coverage(&db).1, 11);
    client.stop().await;
    done(&f);
}

#[tokio::test]
async fn ambiguous_patch_wakes_live_repair_without_replaying_the_mutation() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = seeded(&f, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let write = arm(&f, account::UPDATE_NOTIFICATION_SETTING);
    f.state.lock().unwrap().account_data.preview = true;
    expect(
        &f,
        account::UPDATE_NOTIFICATION_SETTING,
        change(),
        HandlerOutcome::error(ErrorCode::Unavailable, "private diagnostic"),
    );
    let account = client.account();
    let mut command = Box::pin(account.change_notification_preference(OWNER, Users, patch()));
    tokio::select! {
        _ = &mut command => panic!("patch completed before receipt"),
        result = timeout(WAIT, write.entered.notified()) => result.unwrap(),
    }
    let gate = arm(&f, account::GET_NOTIFICATION_SETTINGS);
    client.start_foreground_sync().await.unwrap();
    write.released.notify_one();
    let error = command.await.err().unwrap();
    assert!(error.is_unknown_outcome());
    assert!(!error.to_string().contains("private diagnostic"));
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    assert_eq!(coverage(&db).1, 11);
    gate.released.notify_one();
    wait_repaired(&db).await;
    let row = stable_snapshot(|| account.local_notification_preference(OWNER, Users))
        .await
        .unwrap()
        .unwrap();
    assert!(row.fresh && row.value.enabled == Some(true));
    assert_eq!(row.value.preview, Some(true));
    client.stop().await;
    done(&f);
}

#[tokio::test]
async fn nested_singular_preferences_never_commit_last_value_wins() {
    use mutation_response::{joined, message, scalar};
    let setting = NotificationSetting {
        scope: Users as i32,
        enabled: Some(false),
        preview: Some(true),
        sound: String::new(),
    };
    let mut cases = Vec::new();
    for row in [
        joined([scalar(1, Groups as u64), setting.encode_to_vec()]),
        joined([scalar(2, 1), setting.encode_to_vec()]),
        joined([scalar(3, 2), setting.encode_to_vec()]),
    ] {
        cases.push((account::UPDATE_NOTIFICATION_SETTING, message(1, row)));
    }
    let mut settings = reset().settings;
    settings[0].scope = Users as i32;
    let wire = joined([
        message(
            1,
            joined([scalar(1, Channels as u64), settings[0].encode_to_vec()]),
        ),
        message(
            1,
            NotificationSetting {
                scope: Groups as i32,
                ..settings[0].clone()
            }
            .encode_to_vec(),
        ),
        message(
            1,
            NotificationSetting {
                scope: Channels as i32,
                ..settings[0].clone()
            }
            .encode_to_vec(),
        ),
    ]);
    cases.push((account::RESET_NOTIFICATION_SETTINGS, wire));
    for row in [
        joined([
            scalar(1, PrivacyTopic::ProfilePhoto as u64),
            scalar(1, Calls as u64),
            scalar(2, Nobody as u64),
        ]),
        joined([
            scalar(1, Calls as u64),
            scalar(2, Contacts as u64),
            scalar(2, Nobody as u64),
        ]),
    ] {
        cases.push((account::SET_PRIVACY, message(1, row)));
    }
    // Each corrupt reply requests domain-wide repair; do not race that withdrawal
    // with another intentional mutation in this wire-validation fixture.
    for (method, wire) in cases {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = seeded(&f, &path).await;
        let account = client.account();
        let reply = HandlerOutcome::Payload(wire);
        let result = match method {
            account::UPDATE_NOTIFICATION_SETTING => {
                expect(&f, method, change(), reply);
                account
                    .change_notification_preference(OWNER, Users, patch())
                    .await
                    .map(|_| ())
            }
            account::RESET_NOTIFICATION_SETTINGS => {
                expect(&f, method, ResetNotificationSettingsRequest {}, reply);
                account.reset_notification_preferences(OWNER).await
            }
            _ => {
                expect(&f, method, privacy_request(false), reply);
                account
                    .change_privacy_preference(OWNER, Calls, Nobody, Some(vec![]))
                    .await
                    .map(|_| ())
            }
        };
        assert!(
            matches!(result, Err(TinkleError::Codec(_))),
            "{method}: {:?}",
            result.err()
        );
        client.stop().await;
        drop(client);
        let reader = reopen(&f, &path, store).await;
        if method == account::SET_PRIVACY {
            assert!(stable_snapshot(|| async {
                reader
                    .account()
                    .local_privacy_preference(OWNER, Calls)
                    .await
            })
            .await
            .unwrap()
            .is_none());
        } else {
            for category in if method == account::RESET_NOTIFICATION_SETTINGS {
                vec![Users, Groups, Channels]
            } else {
                vec![Users]
            } {
                assert!(stable_snapshot(|| async {
                    reader
                        .account()
                        .local_notification_preference(OWNER, category)
                        .await
                })
                .await
                .unwrap()
                .is_none());
            }
        }
        reader.start_foreground_sync().await.unwrap();
        wait_repaired(&rusqlite::Connection::open(&path).unwrap()).await;
        reader.stop().await;
        done(&f);
    }
}
