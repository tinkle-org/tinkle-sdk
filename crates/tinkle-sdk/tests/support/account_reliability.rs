//! Fair repair under persistent failures and cancellation, through encrypted Returning RPCs.
use super::*;

#[derive(Default)]
pub(super) struct Script {
    roster: bool,
    fail_first_page: bool,
    basic: Vec<Vec<i64>>,
    full: Vec<i64>,
    privacy: Vec<i32>,
    held_privacy: Option<i32>,
    privacy_gate: Option<Arc<ProbeControl>>,
}

impl Script {
    pub(super) fn gate(&self, method: &str) -> Option<Arc<ProbeControl>> {
        (method == account::GET_PRIVACY && self.privacy.last() == self.held_privacy.as_ref())
            .then(|| self.privacy_gate.clone())
            .flatten()
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        if method == account::GET_PRIVACY {
            self.privacy
                .push(GetPrivacyRequest::decode(bytes).unwrap().kind);
        }
        if method == users::GET_USER_COMPLETE {
            self.full
                .push(GetUserCompleteRequest::decode(bytes).unwrap().user_id);
        }
        if !self.roster {
            return None;
        }
        Some(match method {
            contacts::GET_CONTACTS => payload(GetContactsResponse {
                saved_count: 105,
                contacts: (1000..1105)
                    .map(|user_id| Contact {
                        user_id,
                        custom_id: user_id.to_string(),
                        first_name: format!("Peer {user_id}"),
                        ..Default::default()
                    })
                    .collect(),
            }),
            users::GET_USERS => {
                let ids: Vec<_> = GetUsersRequest::decode(bytes)
                    .unwrap()
                    .users
                    .into_iter()
                    .map(|u| u.user_id)
                    .collect();
                self.basic.push(ids.clone());
                if self.fail_first_page && ids.contains(&1000) {
                    HandlerOutcome::error(ErrorCode::Unavailable, "persistent first page failure")
                } else {
                    payload(GetUsersResponse {
                        users: ids
                            .into_iter()
                            .map(|id| User {
                                user_type: Some(user::UserType::Data(user::UserData {
                                    id,
                                    name: Some(format!("Peer {id}")),
                                    ..Default::default()
                                })),
                            })
                            .collect(),
                    })
                }
            }
            users::GET_USER_COMPLETE => {
                let id = GetUserCompleteRequest::decode(bytes).unwrap().user_id;
                if id == OWNER {
                    return None;
                }
                payload(GetUserCompleteResponse {
                    id,
                    name: Some(format!("Peer {id}")),
                    about: Some("Authorized extended value".into()),
                    ..Default::default()
                })
            }
            _ => return None,
        })
    }
}

#[tokio::test]
async fn persistent_first_basic_page_failure_does_not_starve_tail_or_settings_or_spin() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    {
        let mut state = fixture.state.lock().unwrap();
        state.account_data.reliability.roster = true;
        state.account_data.reliability.fail_first_page = true;
    }
    let client = open(&fixture, &path);
    activate_fenced(&client, FencedStore::new(fixture.store.clone())).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    client.start_foreground_sync().await.unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            let tail: i64 = db.query_row(
                "SELECT count(*) FROM directory_v1 WHERE user_id>=1100 AND extended IS NOT NULL",
                [], |r| r.get(0),
            ).unwrap();
            if tail == 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("persistent head failure starved unrelated IDs");
    assert_eq!(coverage(&db).1, 12);
    assert!(matches!(
        stable_snapshot(|| client.local_user_profile(OWNER, 1104)).await.unwrap(),
        LocalUser::Visible { profile } if profile.about.as_deref()==Some("Authorized extended value")
    ));
    assert!(matches!(
        stable_snapshot(|| client.local_user_profile(OWNER, 1000))
            .await
            .unwrap(),
        LocalUser::Unknown { .. }
    ));
    assert!(client.local_user_profile(91, 1104).await.is_err());
    let requests = || {
        fixture
            .state
            .lock()
            .unwrap()
            .account_data
            .reliability
            .basic
            .len()
    };
    let before = requests();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        requests() <= before + 2,
        "failed-only work spun without input"
    );
    assert!(requests() < 12, "unbounded retry while draining one tail");
    client.stop().await;
}

#[tokio::test]
async fn sustained_privacy_cancellation_rotates_to_unrelated_settings() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (writer, store) = foreground(&fixture, &path).await;
    writer.stop().await;
    drop(writer);
    let client = open(&fixture, &path);
    client.restore_active_enrollment(store).await.unwrap();
    review_ready(&client).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let before: i64 = db
        .query_row(
            "SELECT revision FROM account_preferences_v1 WHERE slot=11",
            [],
            |r| r.get(0),
        )
        .unwrap();
    db.execute_batch("CREATE TABLE disclosed(value BLOB); CREATE TRIGGER audit_privacy AFTER UPDATE OF payload ON account_preferences_v1 WHEN NEW.slot=1 AND NEW.payload IS NOT NULL BEGIN INSERT INTO disclosed VALUES(NEW.payload); END;").unwrap();
    let privacy = Arc::new(ProbeControl::default());
    privacy.hold.store(true, Ordering::SeqCst);
    {
        let mut state = fixture.state.lock().unwrap();
        state.account_data.reliability.held_privacy = Some(PrivacyTopic::Calls as i32);
        state.account_data.reliability.privacy_gate = Some(privacy.clone());
    }
    client.start_foreground_sync().await.unwrap();
    timeout(WAIT, privacy.entered.notified()).await.unwrap();
    fixture.state.lock().unwrap().account_data.private_calls = true;
    for _ in 0..4 {
        privacy.hold.store(true, Ordering::SeqCst);
        send_hint(
            &fixture,
            "PrivacyChanged",
            PrivacyChanged {
                kind: PrivacyTopic::Calls as i32,
            },
        )
        .await;
        timeout(WAIT, privacy.entered.notified()).await.unwrap();
    }
    // Each cancelled privacy read must yield to the later, unrelated gallery slot.
    let gallery: i64 = db
        .query_row(
            "SELECT revision FROM account_preferences_v1 WHERE slot=11",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(gallery > before, "privacy churn starved the gallery");
    // No cancelled, more-permissive privacy reply may commit, even transiently.
    let disclosed: i64 = db
        .query_row("SELECT count(*) FROM disclosed", [], |r| r.get(0))
        .unwrap();
    assert_eq!(disclosed, 0);
    privacy.hold.store(false, Ordering::SeqCst);
    privacy.released.notify_waiters();
    fixture.state.lock().unwrap().account_data.held = None;
    send_hint(
        &fixture,
        "PrivacyChanged",
        PrivacyChanged {
            kind: PrivacyTopic::Calls as i32,
        },
    )
    .await;
    observer_until(|| {
        let payload: Option<Vec<u8>> = db
            .query_row(
                "SELECT payload FROM account_preferences_v1 WHERE slot=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        payload.is_some_and(|b| {
            PrivacySetting::decode(&*b).unwrap().allow_value == PrivacyAudience::Nobody as i32
        })
    })
    .await;
    assert_eq!(
        stable_snapshot(|| async {
            client
                .account()
                .local_privacy_preference(OWNER, PrivacyTopic::Calls)
                .await
        })
        .await
        .unwrap()
        .unwrap()
        .value
        .audience,
        PrivacyAudience::Nobody
    );
    let stale = PrivacySetting {
        kind: PrivacyTopic::Calls as i32,
        allow_value: PrivacyAudience::Contacts as i32,
        rules: vec![],
    }
    .encode_to_vec();
    let late: i64 = db
        .query_row(
            "SELECT count(*) FROM disclosed WHERE value=?",
            [stale],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(late, 0, "late cancelled response restored permissive rules");
    client.stop().await;
}

#[tokio::test]
async fn sustained_roster_cancellation_rotates_to_peers_and_does_not_publish_old_contacts() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (writer, store) = foreground(&fixture, &path).await;
    writer.stop().await;
    drop(writer);
    let client = open(&fixture, &path);
    client.restore_active_enrollment(store).await.unwrap();
    review_ready(&client).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE disclosed(value BLOB); CREATE TRIGGER audit_roster AFTER UPDATE OF contacts ON directory_v1 WHEN NEW.contacts IS NOT NULL AND instr(NEW.contacts,'Ari')>0 BEGIN INSERT INTO disclosed VALUES(NEW.contacts); END;").unwrap();
    let mut roster = arm(&fixture, contacts::GET_CONTACTS);
    client.start_foreground_sync().await.unwrap();
    timeout(WAIT, roster.entered.notified()).await.unwrap();
    fixture.state.lock().unwrap().account_data.peer = Some("Ren");
    for _ in 0..4 {
        let next = arm(&fixture, contacts::GET_CONTACTS);
        send_hint(&fixture, "ContactsChanged", ContactsChanged {}).await;
        timeout(WAIT, next.entered.notified()).await.unwrap();
        roster.released.notify_one();
        roster = next;
    }
    let peer_reads = fixture
        .state
        .lock()
        .unwrap()
        .account_data
        .reliability
        .full
        .iter()
        .filter(|&&id| id == PEER)
        .count();
    assert!(peer_reads >= 2, "roster churn starved the existing peer");
    assert_eq!(coverage(&db).1, 12, "roster churn starved settings");
    let disclosed: i64 = db
        .query_row("SELECT count(*) FROM disclosed", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        disclosed, 0,
        "cancelled roster reply disclosed old contact names"
    );
    assert!(
        stable_snapshot(|| client.local_contacts(OWNER, String::new(), 0, 10))
            .await
            .unwrap()
            .is_none()
    );
    roster.released.notify_one();
    fixture.state.lock().unwrap().account_data.held = None;
    observer_until(|| {
        db.query_row(
            "SELECT count(*) FROM directory_v1 WHERE contacts IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
            == 1
    })
    .await;
    assert_eq!(
        stable_snapshot(|| client.local_contacts(OWNER, "ren".into(), 0, 10))
            .await
            .unwrap()
            .unwrap()
            .contacts
            .len(),
        1
    );
    let late: i64 = db
        .query_row("SELECT count(*) FROM disclosed", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        late, 0,
        "late cancelled response restored old contact names"
    );
    client.stop().await;
}
