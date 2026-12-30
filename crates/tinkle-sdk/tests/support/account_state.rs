//! Encrypted account reads and live repair against a file-backed private cache.
use super::*;
use std::path::Path;
use tinkle_sdk::{
    LocalUser, NotificationCategory, PrivacyAudience, PrivacyTopic, SensitiveContentPreference,
    Storage, TinkleError,
};
use tinkle_sdk_schema::methods::{
    accountservice as account, contactsservice as contacts, usersservice as users,
};
use tokio::time::timeout;

const OWNER: i64 = 42;
const PEER: i64 = 77;
const WAIT: Duration = Duration::from_secs(5);

// Retry only a raced local snapshot, never a failed store, mutation or semantic value.
async fn stable_snapshot<T, F, Fut>(mut read: F) -> Result<T, TinkleError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, TinkleError>>,
{
    timeout(WAIT, async {
        loop {
            match read().await {
                Err(TinkleError::Sync(reason))
                    if matches!(
                        reason.as_str(),
                        "directory scope changed"
                            | "account preference scope changed"
                            | "read scope changed"
                    ) =>
                {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
    })
    .await
    .expect("final snapshot never stabilized")
}

#[tokio::test]
async fn snapshot_retry_preserves_non_scope_errors_and_first_successful_value() {
    for reason in [
        "directory scope changed",
        "account preference scope changed",
        "read scope changed",
    ] {
        let mut calls = 0;
        let value = stable_snapshot(|| {
            calls += 1;
            std::future::ready(if calls == 1 {
                Err(TinkleError::Sync(reason.into()))
            } else {
                Ok(Some(false))
            })
        })
        .await
        .unwrap();
        assert_eq!(value, Some(false));
        assert_eq!(calls, 2);
    }
    for error in [
        TinkleError::CursorStore("injected storage failure".into()),
        TinkleError::SecureStore,
        TinkleError::Sync("unrelated synchronization failure".into()),
        TinkleError::Codec("invalid projection".into()),
        TinkleError::SignedOut,
    ] {
        let expected = std::mem::discriminant(&error);
        let mut error = Some(error);
        let result = stable_snapshot(|| {
            std::future::ready(Err::<(), _>(
                error.take().expect("retried an unexpected read error"),
            ))
        })
        .await;
        assert_eq!(std::mem::discriminant(&result.unwrap_err()), expected);
    }
    let mut calls = 0;
    let value = stable_snapshot(|| {
        calls += 1;
        std::future::ready(Ok(None::<bool>))
    })
    .await
    .unwrap();
    assert_eq!(value, None);
    assert_eq!(calls, 1, "a semantic miss must not be retried");
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "final snapshot never stabilized")]
async fn snapshot_retry_keeps_the_existing_deadline_for_a_stalled_read() {
    let _ = stable_snapshot(std::future::pending::<Result<(), TinkleError>>).await;
}

#[derive(Default)]
pub(super) struct Data {
    viewer: viewer_users::Script,
    contact_scans: usize,
    peer: Option<&'static str>,
    preview: bool,
    blocked: bool,
    private_calls: bool,
    disable_sensitive: bool,
    gallery_revision: Option<u64>,
    deletes: usize,
    tracked: Option<(&'static str, usize)>,
    config_reads: usize,
    writers: preference_writers::Script,
    pub(super) active_date: Option<i64>,
    held: Option<(&'static str, Arc<ProbeControl>)>,
    reliability: reliability::Script,
}

impl Data {
    pub(super) fn gate(&self, method: &str) -> Option<Arc<ProbeControl>> {
        self.reliability.gate(method).or_else(|| {
            self.held
                .as_ref()
                .filter(|(rpc, _)| *rpc == method)
                .map(|(_, gate)| gate.clone())
        })
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        if method == tinkle_sdk_schema::methods::helpservice::GET_CONFIG {
            self.config_reads += 1;
        }
        if let Some((expected, count)) = &mut self.tracked {
            if method == *expected {
                *count += 1;
            }
        }
        if self.writers.expects(method) {
            return Some(self.writers.reply(method, bytes));
        }
        if let Some(reply) = self.viewer.reply(method) {
            return Some(reply);
        }
        if let Some(reply) = self.reliability.reply(method, bytes) {
            return Some(reply);
        }
        if method == contacts::GET_CONTACTS {
            self.contact_scans += 1;
        }
        Some(match method {
            contacts::IMPORT_CONTACTS => payload(ImportContactsResponse {
                imported_contacts: vec![ImportedContact {
                    user_id: PEER,
                    custom_id: "001".into(),
                }],
                ..Default::default()
            }),
            contacts::ADD_CONTACT => payload(AddContactResponse {
                contact: Some(Contact {
                    user_id: PEER,
                    custom_id: "001".into(),
                    first_name: "Edited".into(),
                    ..Default::default()
                }),
                updates: vec![],
            }),
            contacts::DELETE_CONTACTS => payload(DeleteContactsResponse {
                success: true,
                deleted_count: 1,
                ..Default::default()
            }),
            contacts::DELETE_BY_PHONES
            | contacts::RESET_SAVED
            | contacts::BLOCK
            | contacts::UNBLOCK => {
                // Each of these replies carries its positive acknowledgement at tag 1.
                HandlerOutcome::Payload(vec![8, 1])
            }
            contacts::GET_CONTACTS => payload(GetContactsResponse {
                saved_count: i32::from(self.peer.is_some()),
                contacts: self
                    .peer
                    .into_iter()
                    .map(|name| Contact {
                        user_id: PEER,
                        first_name: name.into(),
                        last_name: None,
                        phone: "+12025550123".into(),
                        custom_id: "001".into(),
                    })
                    .collect(),
            }),
            contacts::GET_SAVED => payload(GetSavedResponse {
                contacts: self
                    .peer
                    .into_iter()
                    .map(|name| SavedContact {
                        first_name: name.into(),
                        phone: "+12025550123".into(),
                        ..Default::default()
                    })
                    .collect(),
            }),
            contacts::GET_BLOCKED => payload(GetBlockedResponse {
                count: i32::from(self.blocked),
                blocked: self
                    .blocked
                    .then_some(PeerBlocked { peer_id: PEER })
                    .into_iter()
                    .collect(),
            }),
            users::GET_USERS => payload(GetUsersResponse {
                users: GetUsersRequest::decode(bytes)
                    .unwrap()
                    .users
                    .into_iter()
                    .map(|input| {
                        let id = input.user_id;
                        let row = match self.peer {
                            Some(name) if id == PEER => user::UserType::Data(user::UserData {
                                id,
                                name: Some(name.into()),
                                ..Default::default()
                            }),
                            _ => user::UserType::Empty(user::Empty { id }),
                        };
                        User {
                            user_type: Some(row),
                        }
                    })
                    .collect(),
            }),
            users::GET_USER_COMPLETE
                if GetUserCompleteRequest::decode(bytes).unwrap().user_id == PEER =>
            {
                payload(GetUserCompleteResponse {
                    id: PEER,
                    name: Some(self.peer?.into()),
                    about: Some("Extended".into()),
                    ..Default::default()
                })
            }
            account::UPDATE_NOTIFICATION_SETTING
            | account::RESET_NOTIFICATION_SETTINGS
            | account::SET_PRIVACY => self.writers.reply(method, bytes),
            account::GET_PRIVACY => {
                let kind = GetPrivacyRequest::decode(bytes).unwrap().kind;
                let audience = if self.private_calls && kind == PrivacyTopic::Calls as i32 {
                    PrivacyAudience::Nobody
                } else {
                    PrivacyAudience::Contacts
                };
                payload(GetPrivacyResponse {
                    setting: Some(PrivacySetting {
                        kind,
                        allow_value: audience as i32,
                        rules: vec![],
                    }),
                })
            }
            account::GET_NOTIFICATION_SETTINGS => payload(GetNotificationSettingsResponse {
                settings: (1..=3)
                    .map(|scope| NotificationSetting {
                        scope,
                        enabled: Some(true),
                        preview: Some(scope == 1 && self.preview),
                        sound: "bell".into(),
                    })
                    .collect(),
            }),
            account::GET_CONTENT_SETTINGS => payload(GetContentSettingsResponse {
                settings: Some(ContentSettings {
                    scopes: if self.disable_sensitive {
                        vec![]
                    } else {
                        vec![ContentScope::Sensitive as i32]
                    },
                }),
            }),
            account::GET_PROFILE_PHOTOS => {
                let revision = self.gallery_revision.unwrap_or(1);
                let photos = if revision == 2 {
                    vec![ProfilePhoto {
                        photo_id: 9,
                        user_id: OWNER,
                        file_id: 81,
                        ..Default::default()
                    }]
                } else {
                    vec![]
                };
                payload(GetProfilePhotosResponse {
                    gallery_revision: Some(revision),
                    selected_photo_id: Some(if photos.is_empty() { 0 } else { 9 }),
                    photos,
                })
            }
            account::DELETE_PROFILE_PHOTO => {
                let request = DeleteProfilePhotoRequest::decode(bytes).unwrap();
                self.deletes += 1;
                assert_eq!((request.photo_id, request.expected_revision), (9, 2));
                self.gallery_revision = Some(3);
                payload(DeleteProfilePhotoResponse {
                    deleted: true,
                    selected_photo_id: 0,
                    gallery_revision: 3,
                    ..Default::default()
                })
            }
            _ => return None,
        })
    }
}

fn open(fixture: &Fixture, path: &Path) -> Client {
    Client::new_sqlite(
        fixture.config.clone(),
        support::source(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    )
}

// Observe commits independently, before any application query or subscription.
fn coverage(db: &rusqlite::Connection) -> (i64, i64) {
    db.query_row("SELECT (SELECT count(*) FROM directory_v1 WHERE principal='user:42' AND extended IS NOT NULL),
                         (SELECT count(*) FROM account_preferences_v1 WHERE principal='user:42' AND payload IS NOT NULL)",
                 [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
}

async fn foreground(fixture: &Fixture, path: &Path) -> (Client, Arc<FencedStore>) {
    fixture.state.lock().unwrap().account_data.peer = Some("Ari");
    let client = open(fixture, path);
    let store = FencedStore::new(fixture.store.clone());
    activate_fenced(&client, store.clone()).await;
    client.start_foreground_sync().await.unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    observer_until(|| coverage(&db) == (1, 12)).await;
    (client, store)
}

async fn check_local(client: &Client, fresh: bool) {
    // Capture the read-only batch within one deadline; never retry its assertions.
    let (
        contacts,
        saved,
        blocked,
        users,
        profile,
        privacy,
        notifications,
        content,
        gallery,
        devices,
    ) = stable_snapshot(|| async {
        let account = client.account();
        Ok((
            client.local_contacts(OWNER, "ARI".into(), 0, 10).await?,
            client
                .local_saved_contacts(OWNER, "0123".into(), 0, 10)
                .await?,
            client.local_is_blocked(OWNER, PEER).await?,
            client.local_users(OWNER, vec![PEER, 99]).await?,
            client.local_user_profile(OWNER, PEER).await?,
            account
                .local_privacy_preference(OWNER, PrivacyTopic::Calls)
                .await?,
            account
                .local_notification_preference(OWNER, NotificationCategory::Users)
                .await?,
            account.local_sensitive_content(OWNER).await?,
            account.local_owner_photo_gallery(OWNER).await?,
            account.local_session_summaries(OWNER).await?,
        ))
    })
    .await
    .unwrap();
    let contacts = contacts.unwrap();
    assert_eq!(contacts.contacts.len(), 1);
    assert_eq!(contacts.contacts[0].user_id, PEER);
    let saved = saved.unwrap();
    assert_eq!(saved.contacts.len(), 1);
    assert_eq!(blocked, Some(false));
    assert!(
        matches!(&users[0], LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ari") && profile.about.is_none())
    );
    assert!(matches!(users[1], LocalUser::Unknown { user_id: 99 }));
    assert!(
        matches!(profile, LocalUser::Visible { profile } if profile.about.as_deref() == Some("Extended") && profile.phone_number.is_none())
    );
    let account = client.account();
    let privacy = privacy.unwrap();
    assert_eq!(privacy.value.audience, PrivacyAudience::Contacts);
    assert_eq!(privacy.fresh, fresh);
    let notifications = notifications.unwrap();
    assert_eq!(notifications.value.preview, Some(false));
    assert_eq!(notifications.value.enabled, Some(true));
    assert_eq!(content.unwrap().value, SensitiveContentPreference::Enabled);
    let gallery = gallery.unwrap();
    assert!(gallery.value.ids.is_empty());
    let devices = devices.unwrap();
    assert_eq!(devices.value.len(), 1);
    assert!(devices.value[0].current);
    assert_eq!(devices.value[0].device_model, "fixture-device");
    assert!(client.local_users(91, vec![PEER]).await.is_err());
    assert!(account.local_session_summaries(91).await.is_err());
}

#[tokio::test]
async fn background_commits_survive_reopen_and_local_reads_never_retrieve() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (writer, store) = foreground(&fixture, &path).await;
    check_local(&writer, true).await;
    writer.stop().await;
    drop(writer);

    // Online, but without the foreground worker: any retrieval here comes from a read.
    let db = rusqlite::Connection::open(&path).unwrap();
    let review_revision = || {
        db.query_row(
            "SELECT revision FROM account_preferences_v1 WHERE principal='user:42' AND slot=12",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    let original = review_revision();
    let reader = open(&fixture, &path);
    reader.restore_active_enrollment(store).await.unwrap();
    review_ready(&reader).await;
    // The review stream publishes before its private projection commits.
    observer_until(|| review_revision() > original).await;
    let calls = fixture.state.lock().unwrap().application_calls;
    let revisions = reader.subscribe_account_revisions(OWNER).await.unwrap();
    let initial = timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(initial.directory > 0 && initial.preferences > 0);
    assert!(reader.subscribe_account_revisions(91).await.is_err());
    check_local(&reader, false).await;
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    assert!(reader.logout().await.unwrap());
    assert!(timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .is_none());
    assert!(reader.local_user_profile(OWNER, PEER).await.is_err());
    assert!(reader
        .account()
        .local_session_summaries(OWNER)
        .await
        .is_err());
    let remaining: i64 = db
        .query_row(
            "SELECT (SELECT count(*) FROM directory_v1) +
                    (SELECT count(*) FROM account_preferences_v1)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0);
    reader.stop().await;
}

fn arm(fixture: &Fixture, rpc: &'static str) -> Arc<ProbeControl> {
    let gate = Arc::new(ProbeControl::default());
    gate.hold.store(true, Ordering::SeqCst);
    fixture.state.lock().unwrap().account_data.held = Some((rpc, gate.clone()));
    gate
}

// The Returning handler has observed the request and prepared the response, but
// cannot deliver it until the test releases the gate. Keep counting across reopen.
async fn dispatched(
    f: &Fixture,
    method: &'static str,
    command: impl std::future::Future<Output = impl std::fmt::Debug>,
) -> Arc<ProbeControl> {
    let gate = arm(f, method);
    f.state.lock().unwrap().account_data.tracked = Some((method, 0));
    tokio::select! {
        result = command => panic!("{method} completed before reply: {result:?}; dispatches: {:?}",
            f.state.lock().unwrap().account_data.tracked),
        result = timeout(WAIT, gate.entered.notified()) => result.unwrap(),
    }
    gate
}

fn assert_once(f: &Fixture, method: &str) {
    assert_eq!(
        f.state.lock().unwrap().account_data.tracked,
        Some((method, 1))
    );
}

#[tokio::test]
async fn cancelled_identity_and_gallery_commands_leave_owner_reads_due() {
    use preference_writers::expect;
    const PHONE: &str = "+15555550123";
    for method in [
        account::UPDATE_PROFILE,
        account::UPDATE_USERNAME,
        account::CHANGE_PHONE_NUMBER,
        account::SELECT_PROFILE_PHOTO,
        account::DELETE_PROFILE_PHOTO,
    ] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        f.state.lock().unwrap().account_data.gallery_revision = Some(2);
        // This fixture cancels account work, not discovery; park its periodic DB polls.
        let discovery = arm(&f, tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS);
        let (client, _) = foreground(&f, &path).await;
        timeout(WAIT, discovery.entered.notified()).await.unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        let visible = || {
            db.query_row(
            "SELECT EXISTS(SELECT 1 FROM self_profile_v1 WHERE principal='user:42' AND phone IS NOT NULL)",
            [], |row| row.get::<_, bool>(0),
        ).unwrap()
        };
        observer_until(visible).await;
        let account = client.account();
        if matches!(
            method,
            account::SELECT_PROFILE_PHOTO | account::DELETE_PROFILE_PHOTO
        ) {
            let gallery = stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
                .await
                .unwrap()
                .unwrap();
            assert!(gallery.fresh);
            assert_eq!((gallery.value.revision, gallery.value.selected), (2, 9));
        }
        let mut challenge = None;
        match method {
            account::UPDATE_USERNAME => expect(
                &f,
                method,
                UpdateUsernameRequest {
                    username: "edited".into(),
                },
                payload(UpdateUsernameResponse {
                    username: Some(Username {
                        username: "edited".into(),
                        assigned_at: None,
                    }),
                    ..Default::default()
                }),
            ),
            account::CHANGE_PHONE_NUMBER => {
                expect(
                    &f,
                    account::SEND_CHANGE_PHONE_CODE,
                    SendChangePhoneCodeRequest {
                        phone_number: PHONE.into(),
                        lang_code: "en".into(),
                    },
                    payload(SendChangePhoneCodeResponse {
                        verification_id: "single".into(),
                        ..Default::default()
                    }),
                );
                challenge = Some(
                    account
                        .begin_phone_change(OWNER, PHONE.into(), "en".into())
                        .await
                        .unwrap(),
                );
                expect(
                    &f,
                    method,
                    ChangePhoneNumberRequest {
                        phone_number: PHONE.into(),
                        verification_id: "single".into(),
                        code: "123456".into(),
                    },
                    payload(ChangePhoneNumberResponse {
                        phone_number: PHONE.into(),
                        ..Default::default()
                    }),
                );
            }
            account::SELECT_PROFILE_PHOTO => expect(
                &f,
                method,
                SelectProfilePhotoRequest {
                    photo_id: 9,
                    expected_revision: 2,
                },
                payload(SelectProfilePhotoResponse {
                    photo: Some(ProfilePhoto {
                        photo_id: 9,
                        user_id: OWNER,
                        file_id: 81,
                        ..Default::default()
                    }),
                    gallery_revision: 2,
                    ..Default::default()
                }),
            ),
            _ => (), // The fixture already serves profile patches and photo deletion.
        }
        let mut command = Box::pin(async {
            match method {
                account::UPDATE_PROFILE => account
                    .patch_profile(
                        OWNER,
                        tinkle_sdk::ProfilePatch {
                            name: Some("Edited".into()),
                            about: None,
                        },
                    )
                    .await
                    .map(drop),
                account::UPDATE_USERNAME => account
                    .change_username(OWNER, "edited".into())
                    .await
                    .map(drop),
                account::CHANGE_PHONE_NUMBER => challenge
                    .as_ref()
                    .unwrap()
                    .submit_code("123456".into())
                    .await
                    .map(drop),
                account::SELECT_PROFILE_PHOTO => {
                    account.select_owner_photo(OWNER, 9, 2).await.map(drop)
                }
                _ => account.delete_owner_photo(OWNER, 9, 2).await.map(drop),
            }
        });
        let write = dispatched(&f, method, &mut command).await;
        let gallery = matches!(
            method,
            account::SELECT_PROFILE_PHOTO | account::DELETE_PROFILE_PHOTO
        );
        if gallery {
            assert!(
                stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
                    .await
                    .unwrap()
                    .is_none(),
                "gallery was still visible after dispatch, before dropping the command"
            );
        }
        let read = {
            let mut state = f.state.lock().unwrap();
            state.profile_name = Some("Authoritative");
            state.account_data.gallery_revision = Some(4);
            state.profile_control.hold.store(true, Ordering::SeqCst);
            state.profile_control.clone()
        };
        let photos = gallery.then(|| arm(&f, account::GET_PROFILE_PHOTOS));
        drop(command);
        write.released.notify_one();
        timeout(WAIT, read.entered.notified()).await.unwrap();
        assert!(account.local_self_profile().await.unwrap().is_none());
        if let Some(challenge) = challenge {
            assert!(challenge.submit_code("123456".into()).await.is_err());
        }
        if let Some(photos) = photos {
            timeout(WAIT, photos.entered.notified()).await.unwrap();
            assert!(stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
                .await
                .unwrap()
                .is_none());
            photos.released.notify_one();
            observer_until(|| coverage(&db) == (1, 12)).await;
            let row = stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
                .await
                .unwrap()
                .unwrap();
            assert!(row.fresh && row.value.revision == 4 && row.value.ids.is_empty());
        }
        read.released.notify_one();
        observer_until(visible).await;
        let profile = account.local_self_profile().await.unwrap().unwrap();
        assert_eq!(profile.display_name, "Authoritative");
        assert!(profile.phone != PHONE);
        discovery.released.notify_one();
        client.stop().await;
        assert_once(&f, method);
    }
}

#[tokio::test]
async fn replacement_during_contact_commands_cannot_confirm_on_the_original_socket() {
    for method in CONTACT_COMMANDS {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let (client, store) = preference_writers::seeded(&f, &path).await;
        let mut command = Box::pin(contact_confirmation(&client, method));
        let write = dispatched(&f, method, &mut command).await;
        store.reset_namespace().await;
        write.released.notify_one();
        assert!(
            !timeout(WAIT, command).await.unwrap(),
            "late confirmation: {method}"
        );
        client.stop().await;
        assert_once(&f, method);
    }
}

const CONTACT_COMMANDS: [&str; 7] = [
    contacts::IMPORT_CONTACTS,
    contacts::ADD_CONTACT,
    contacts::DELETE_CONTACTS,
    contacts::DELETE_BY_PHONES,
    contacts::RESET_SAVED,
    contacts::BLOCK,
    contacts::UNBLOCK,
];

async fn contact_confirmation(client: &Client, method: &str) -> bool {
    use tinkle_sdk::contact_reads::{
        AddContactOutcome, ContactBlockOutcome, DeleteContactsOutcome, ImportContactsOutcome,
        SavedContactsOutcome,
    };
    let input = tinkle_sdk::contact_reads::ContactInput {
        user_id: Some(PEER),
        first_name: "Edited".into(),
        last_name: None,
        phone: None,
        custom_id: "001".into(),
    };
    match method {
        contacts::IMPORT_CONTACTS => matches!(
            client.import_contacts(OWNER, vec![input]).await,
            Ok(ImportContactsOutcome::Confirmed { .. })
        ),
        contacts::ADD_CONTACT => matches!(
            client.add_contact(OWNER, input).await,
            Ok(AddContactOutcome::Confirmed { .. })
        ),
        contacts::DELETE_CONTACTS => matches!(
            client.delete_contacts(OWNER, vec![input.custom_id]).await,
            Ok(DeleteContactsOutcome::Confirmed { .. })
        ),
        contacts::DELETE_BY_PHONES => matches!(
            client
                .delete_saved_contacts(OWNER, vec!["+12025550123".into()])
                .await,
            Ok(SavedContactsOutcome::Confirmed)
        ),
        contacts::RESET_SAVED => matches!(
            client.clear_saved_contacts(OWNER).await,
            Ok(SavedContactsOutcome::Confirmed)
        ),
        contacts::BLOCK => matches!(
            client.block_user(OWNER, PEER).await,
            Ok(ContactBlockOutcome::Confirmed)
        ),
        _ => matches!(
            client.unblock_user(OWNER, PEER).await,
            Ok(ContactBlockOutcome::Confirmed)
        ),
    }
}

#[tokio::test]
async fn cancelled_contact_commands_leave_directory_withdrawn_until_worker_repair() {
    for method in CONTACT_COMMANDS {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        f.state.lock().unwrap().account_data.blocked = method == contacts::UNBLOCK;
        let (client, _) = foreground(&f, &path).await;
        let db = rusqlite::Connection::open(path).unwrap();
        let block = matches!(method, contacts::BLOCK | contacts::UNBLOCK);
        let mut command = Box::pin(contact_confirmation(&client, method));
        let write = dispatched(&f, method, &mut command).await;
        assert_eq!(coverage(&db), (0, 12));
        {
            let mut state = f.state.lock().unwrap();
            state.account_data.blocked = method == contacts::BLOCK;
            state.account_data.peer = Some("Repaired");
        }
        let read = arm(
            &f,
            if block {
                contacts::GET_BLOCKED
            } else {
                contacts::GET_CONTACTS
            },
        );
        drop(command);
        write.released.notify_one();
        timeout(WAIT, read.entered.notified()).await.unwrap();
        if block {
            assert_eq!(
                stable_snapshot(|| client.local_is_blocked(OWNER, PEER))
                    .await
                    .unwrap(),
                None
            );
        } else {
            assert!(
                stable_snapshot(|| client.local_contacts(OWNER, String::new(), 0, 10))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                stable_snapshot(|| client.local_saved_contacts(OWNER, String::new(), 0, 10))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        read.released.notify_one();
        observer_until(|| coverage(&db) == (1, 12)).await;
        if block {
            assert_eq!(
                stable_snapshot(|| client.local_is_blocked(OWNER, PEER))
                    .await
                    .unwrap(),
                Some(method == contacts::BLOCK)
            );
        } else {
            let saved =
                stable_snapshot(|| client.local_saved_contacts(OWNER, "Repaired".into(), 0, 10))
                    .await
                    .unwrap()
                    .unwrap();
            let roster = stable_snapshot(|| client.local_contacts(OWNER, "Repaired".into(), 0, 10))
                .await
                .unwrap()
                .unwrap();
            assert_eq!((saved.contacts.len(), roster.contacts.len()), (1, 1));
        }
        client.stop().await;
        assert_once(&f, method);
    }
}

#[tokio::test]
async fn withdrawal_without_foreground_sync_survives_offline_restore() {
    let mut fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, store) = foreground(&fixture, &path).await;
    client.stop().await;
    drop(client);
    let reader = open(&fixture, &path);
    reader
        .restore_active_enrollment(store.clone())
        .await
        .unwrap();
    review_ready(&reader).await;
    assert!(!reader.foreground_sync_enabled());
    let calls = fixture.state.lock().unwrap().application_calls;
    let host = fixture
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    for name in ["ContactsChanged", "ContentSettingsChanged"] {
        host.notify(
            prost_types::Any {
                type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                value: vec![],
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    }
    let db = rusqlite::Connection::open(&path).unwrap();
    observer_until(|| coverage(&db) == (0, 11)).await;
    assert_eq!(fixture.state.lock().unwrap().application_calls, calls);
    reader.stop().await;
    drop(reader);
    fixture.task.abort();
    let _ = (&mut fixture.task).await;
    let offline = open(&fixture, &path);
    offline.restore_active_enrollment(store).await.unwrap();
    assert!(!offline.is_connected().await);
    assert!(offline
        .local_contacts(OWNER, String::new(), 0, 10)
        .await
        .unwrap()
        .is_none());
    assert!(offline
        .account()
        .local_sensitive_content(OWNER)
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        offline.local_user_profile(OWNER, PEER).await.unwrap(),
        LocalUser::Unknown { .. }
    ));
    offline.stop().await;
}

async fn send_hint(fixture: &Fixture, name: &str, hint: impl Message) {
    let host = fixture
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|h| !h.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
            value: hint.encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_churn_does_not_restart_bootstrap_or_republish_a_held_slot() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    fixture.state.lock().unwrap().account_data.peer = Some("Ari");
    let client = open(&fixture, &path);
    activate_fenced(&client, FencedStore::new(fixture.store.clone())).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let gate = arm(&fixture, contacts::GET_CONTACTS);
    client.start_foreground_sync().await.unwrap();
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    let revision = || {
        db.query_row(
            "SELECT coalesce(max(revision),0) FROM directory_v1 WHERE user_id=0",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    for _ in 0..8 {
        let before = revision();
        send_hint(&fixture, "UserChanged", UserChanged { user_id: 88 }).await;
        observer_until(|| revision() > before).await;
    }
    let users = arm(&fixture, users::GET_USERS);
    gate.released.notify_one();
    timeout(WAIT, users.entered.notified()).await.unwrap();
    let before = revision();
    send_hint(&fixture, "UserChanged", UserChanged { user_id: 88 }).await;
    observer_until(|| revision() > before).await;
    let extended = arm(&fixture, users::GET_USER_COMPLETE);
    users.released.notify_one();
    timeout(WAIT, extended.entered.notified()).await.unwrap();
    for _ in 0..8 {
        let before = revision();
        send_hint(&fixture, "UserChanged", UserChanged { user_id: 88 }).await;
        observer_until(|| revision() > before).await;
    }
    extended.released.notify_one();
    observer_until(|| {
        db.query_row(
            "SELECT count(*) FROM directory_v1 WHERE user_id=77 AND extended IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
            == 1
    })
    .await;
    client.stop().await;
    assert_eq!(fixture.state.lock().unwrap().account_data.contact_scans, 1);
}

#[tokio::test]
async fn reconciliation_withdraws_profile_and_account_before_foreground_repair() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (writer, store) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let visible = || {
        db.query_row(
            "SELECT count(*) FROM self_profile_v1 WHERE principal='user:42' AND phone IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    observer_until(|| visible() == 1).await;
    writer.stop().await;
    drop(writer);

    let reader = open(&fixture, &path);
    reader.restore_active_enrollment(store).await.unwrap();
    review_ready(&reader).await;
    let account = reader.account();
    assert!(account.local_self_profile().await.unwrap().is_some());
    {
        let mut state = fixture.state.lock().unwrap();
        state.profile_name = Some("Refreshed");
        state.account_data.peer = Some("Ren");
        state.account_data.disable_sensitive = true;
    }
    send_hint(
        &fixture,
        "ReconciliationRequired",
        ReconciliationRequired {},
    )
    .await;
    // Session review can independently repopulate its slot while retrieval is off.
    observer_until(|| visible() == 0 && matches!(coverage(&db), (0, 0 | 1))).await;
    assert!(account.local_self_profile().await.unwrap().is_none());
    assert!(stable_snapshot(|| account.local_sensitive_content(OWNER))
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        stable_snapshot(|| reader.local_user_profile(OWNER, PEER))
            .await
            .unwrap(),
        LocalUser::Unknown { .. }
    ));
    reader.start_foreground_sync().await.unwrap();
    observer_until(|| visible() == 1 && coverage(&db) == (1, 12)).await;
    assert_eq!(
        account
            .local_self_profile()
            .await
            .unwrap()
            .unwrap()
            .display_name,
        "Refreshed"
    );
    assert!(matches!(
        stable_snapshot(|| reader.local_user_profile(OWNER, PEER)).await.unwrap(),
        LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ren")
    ));
    assert_eq!(
        stable_snapshot(|| account.local_sensitive_content(OWNER))
            .await
            .unwrap()
            .unwrap()
            .value,
        SensitiveContentPreference::Disabled
    );
    reader.stop().await;
}

async fn hold_repair(
    fixture: &Fixture,
    name: &str,
    hint: impl Message,
    rpc: &'static str,
) -> Arc<ProbeControl> {
    let gate = arm(fixture, rpc);
    send_hint(fixture, name, hint).await;
    timeout(WAIT, gate.entered.notified())
        .await
        .expect("live hint did not start repair");
    gate
}

#[tokio::test]
async fn live_leaf_hints_withdraw_then_repair_committed_account_state() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let stream = client.subscribe_account_revisions(OWNER).await.unwrap();
    let next = || async {
        timeout(WAIT, stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    };
    let before = next().await;
    fixture.state.lock().unwrap().account_data.peer = Some("Ren");
    let contacts = hold_repair(
        &fixture,
        "ContactsChanged",
        ContactsChanged {},
        contacts::GET_CONTACTS,
    )
    .await;
    let withdrawn = next().await;
    assert!(withdrawn.directory > before.directory);
    assert!(
        stable_snapshot(|| client.local_contacts(OWNER, String::new(), 0, 10))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        stable_snapshot(|| client.local_user_profile(OWNER, PEER))
            .await
            .unwrap(),
        LocalUser::Unknown { .. }
    ));
    contacts.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let repaired = next().await;
    assert!(repaired.directory > withdrawn.directory);
    assert!(
        matches!(stable_snapshot(|| client.local_user_profile(OWNER, PEER)).await.unwrap(), LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ren"))
    );
    assert_eq!(
        stable_snapshot(|| client.local_contacts(OWNER, "ren".into(), 0, 10))
            .await
            .unwrap()
            .unwrap()
            .contacts
            .len(),
        1
    );

    fixture.state.lock().unwrap().account_data.preview = true;
    let notifications = hold_repair(
        &fixture,
        "NotificationSettingsChanged",
        NotificationSettingsChanged { scopes: vec![1] },
        account::GET_NOTIFICATION_SETTINGS,
    )
    .await;
    let withdrawn = next().await;
    assert!(withdrawn.preferences > repaired.preferences);
    let account = client.account();
    assert!(stable_snapshot(
        || account.local_notification_preference(OWNER, NotificationCategory::Users)
    )
    .await
    .unwrap()
    .is_none());
    assert!(stable_snapshot(
        || account.local_notification_preference(OWNER, NotificationCategory::Groups)
    )
    .await
    .unwrap()
    .is_some());
    notifications.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    assert!(next().await.preferences > withdrawn.preferences);
    assert_eq!(
        stable_snapshot(
            || account.local_notification_preference(OWNER, NotificationCategory::Users)
        )
        .await
        .unwrap()
        .unwrap()
        .value
        .preview,
        Some(true)
    );
    stream.stop();
    client.stop().await;
}

#[tokio::test]
async fn invalidated_basic_reply_never_becomes_visible_even_for_one_commit() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch("CREATE TABLE seen(value BLOB); CREATE TRIGGER audit_peer AFTER UPDATE OF basic ON directory_v1 WHEN NEW.user_id=77 AND NEW.basic IS NOT NULL BEGIN INSERT INTO seen VALUES(NEW.basic); END;").unwrap();
    fixture.state.lock().unwrap().account_data.peer = Some("Withdrawn");
    let gate = hold_repair(
        &fixture,
        "UserChanged",
        UserChanged { user_id: PEER },
        users::GET_USERS,
    )
    .await;
    let clock = || {
        db.query_row(
            "SELECT revision FROM directory_v1 WHERE user_id=77",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = clock();
    fixture.state.lock().unwrap().account_data.peer = Some("Current");
    send_hint(&fixture, "UserChanged", UserChanged { user_id: PEER }).await;
    observer_until(|| clock() > before).await;
    gate.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let stale: i64 = db
        .query_row(
            "SELECT count(*) FROM seen WHERE instr(value,'Withdrawn')>0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stale, 0);
    assert!(
        matches!(stable_snapshot(|| client.local_user_profile(OWNER,PEER)).await.unwrap(), LocalUser::Visible{profile} if profile.name.as_deref()==Some("Current"))
    );
    client.stop().await;
}

#[tokio::test]
async fn peer_and_block_hints_withdraw_disclosure_before_authoritative_repair() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    fixture.state.lock().unwrap().account_data.peer = Some("Updated");
    let peer = hold_repair(
        &fixture,
        "UserChanged",
        UserChanged { user_id: PEER },
        users::GET_USERS,
    )
    .await;
    assert!(matches!(
        stable_snapshot(|| client.local_users(OWNER, vec![PEER]))
            .await
            .unwrap()[0],
        LocalUser::Unknown { user_id: PEER }
    ));
    assert!(matches!(
        stable_snapshot(|| client.local_user_profile(OWNER, PEER))
            .await
            .unwrap(),
        LocalUser::Unknown { .. }
    ));
    assert_eq!(
        stable_snapshot(|| client.local_is_blocked(OWNER, PEER))
            .await
            .unwrap(),
        Some(false)
    );
    peer.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    assert!(
        matches!(stable_snapshot(|| client.local_user_profile(OWNER, PEER)).await.unwrap(), LocalUser::Visible { profile } if profile.name.as_deref() == Some("Updated"))
    );

    // A delayed unblock hint must not determine the current membership.
    fixture.state.lock().unwrap().account_data.blocked = true;
    let block = hold_repair(
        &fixture,
        "PeerBlockChanged",
        PeerBlockChanged {
            user_id: PEER,
            blocked: false,
        },
        contacts::GET_BLOCKED,
    )
    .await;
    assert_eq!(
        stable_snapshot(|| client.local_is_blocked(OWNER, PEER))
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        stable_snapshot(|| client.local_user_profile(OWNER, PEER))
            .await
            .unwrap(),
        LocalUser::Unknown { .. }
    ));
    block.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    assert_eq!(
        stable_snapshot(|| client.local_is_blocked(OWNER, PEER))
            .await
            .unwrap(),
        Some(true)
    );
    client.stop().await;
}

#[tokio::test]
async fn privacy_all_notification_scopes_and_content_repair_independently() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let account = client.account();
    fixture.state.lock().unwrap().account_data.private_calls = true;
    let privacy = hold_repair(
        &fixture,
        "PrivacyChanged",
        PrivacyChanged {
            kind: PrivacyTopic::Calls as i32,
        },
        account::GET_PRIVACY,
    )
    .await;
    assert!(
        stable_snapshot(|| account.local_privacy_preference(OWNER, PrivacyTopic::Calls))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        stable_snapshot(|| account.local_privacy_preference(OWNER, PrivacyTopic::Presence))
            .await
            .unwrap()
            .unwrap()
            .value
            .audience,
        PrivacyAudience::Contacts
    );
    privacy.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    assert_eq!(
        stable_snapshot(|| account.local_privacy_preference(OWNER, PrivacyTopic::Calls))
            .await
            .unwrap()
            .unwrap()
            .value
            .audience,
        PrivacyAudience::Nobody
    );

    fixture.state.lock().unwrap().account_data.preview = true;
    let all = hold_repair(
        &fixture,
        "NotificationSettingsChanged",
        NotificationSettingsChanged { scopes: vec![] },
        account::GET_NOTIFICATION_SETTINGS,
    )
    .await;
    let categories = [
        NotificationCategory::Users,
        NotificationCategory::Groups,
        NotificationCategory::Channels,
    ];
    for category in categories {
        assert!(
            stable_snapshot(|| account.local_notification_preference(OWNER, category))
                .await
                .unwrap()
                .is_none()
        );
    }
    all.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    for category in categories {
        let row = stable_snapshot(|| account.local_notification_preference(OWNER, category))
            .await
            .unwrap()
            .unwrap();
        assert!(row.fresh);
        assert_eq!(
            row.value.preview,
            Some(category == NotificationCategory::Users)
        );
    }

    fixture.state.lock().unwrap().account_data.disable_sensitive = true;
    let content = hold_repair(
        &fixture,
        "ContentSettingsChanged",
        ContentSettingsChanged {},
        account::GET_CONTENT_SETTINGS,
    )
    .await;
    assert!(stable_snapshot(|| account.local_sensitive_content(OWNER))
        .await
        .unwrap()
        .is_none());
    content.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    assert_eq!(
        stable_snapshot(|| account.local_sensitive_content(OWNER))
            .await
            .unwrap()
            .unwrap()
            .value,
        SensitiveContentPreference::Disabled
    );
    client.stop().await;
}

#[tokio::test]
async fn durable_profile_commit_with_unrelated_siblings_repairs_only_by_gallery_read() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.db");
    let (client, _) = Box::pin(foreground(&f, &path)).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let request = SetProfilePhotoRequest {
        request_id: "11111111-1111-4111-8111-111111111111".into(),
        expected_revision: 1,
        source: Some(ProfilePhotoSource {
            file_id: 81,
            metadata: Some(ImageMetadata {
                width: 2,
                height: 2,
                format: 1,
                validation: Some(MediaValidation {
                    profile: 1,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    let status = ProfilePhotoUpdate {
        request_id: request.request_id.clone(),
        state: 3,
        revision: 1,
        gallery_revision: 2,
        reference_withheld: Some(true),
        retain_until: Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        }),
        ..Default::default()
    };
    preference_writers::expect(
        &f,
        account::SET_PROFILE_PHOTO,
        request.clone(),
        payload(SetProfilePhotoResponse {
            gallery_revision: 2,
            photo_update: Some(status.clone()),
            updates: vec![Update {
                change: Some(update::Change::ProfilePhotosChanged(ProfilePhotosChanged {
                    user_id: PEER,
                })),
            }],
            ..Default::default()
        }),
    );
    let sending = client.sending();
    let id = "profile-change".to_string();
    let command = || tinkle_sdk::photo_replacement::VisualAction::SetProfilePhoto(request.clone());
    let job = sending
        .enqueue_visual_action(OWNER, id.clone(), command())
        .await
        .unwrap();
    f.state.lock().unwrap().account_data.gallery_revision = Some(2);
    let gate = arm(&f, account::GET_PROFILE_PHOTOS);
    let result =
        Box::pin(sending.dispatch_visual_action(OWNER, id.clone(), job.revision, command()))
            .await
            .unwrap();
    assert_eq!(result.state, tinkle_sdk::OutgoingState::ActionSucceeded);
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    let account = client.account();
    assert!(stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .is_none());
    gate.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let gallery = stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!((gallery.revision, gallery.selected), (2, 9));
    assert_eq!(
        sending.retained_profile_photo_update(id).await.unwrap(),
        Some(status)
    );
    client.stop().await;
}

#[tokio::test]
async fn private_gallery_hint_and_confirmed_delete_each_require_a_fresh_snapshot() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let account = client.account();
    fixture.state.lock().unwrap().account_data.gallery_revision = Some(2);
    let gallery = hold_repair(
        &fixture,
        "ProfilePhotosChanged",
        ProfilePhotosChanged { user_id: OWNER },
        account::GET_PROFILE_PHOTOS,
    )
    .await;
    assert!(stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .is_none());
    gallery.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let snapshot = stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!((snapshot.revision, snapshot.selected), (2, 9));
    assert_eq!(snapshot.ids, [9]);

    let repair = arm(&fixture, account::GET_PROFILE_PHOTOS);
    let receipt = account
        .delete_owner_photo(OWNER, snapshot.selected, snapshot.revision)
        .await
        .unwrap();
    assert_eq!(
        receipt,
        tinkle_sdk::OwnerPhotoReceipt::Confirmed {
            gallery_revision: 3,
            selected_photo_id: 0
        }
    );
    timeout(WAIT, repair.entered.notified()).await.unwrap();
    assert!(stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .is_none());
    repair.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let cleared = stable_snapshot(|| account.local_owner_photo_gallery(OWNER))
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!((cleared.revision, cleared.selected), (3, 0));
    assert!(cleared.ids.is_empty());
    client.stop().await;
    assert_eq!(fixture.state.lock().unwrap().account_data.deletes, 1);
}

#[tokio::test]
async fn session_hint_withdraws_summary_without_revoking_authorization() {
    let fixture = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let (client, _) = foreground(&fixture, &path).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let account = client.account();
    fixture.state.lock().unwrap().account_data.active_date = Some(10);
    let sessions = hold_repair(
        &fixture,
        "SessionChanged",
        SessionChanged {
            session_id: SESSION.into(),
        },
        account::GET_SESSIONS,
    )
    .await;
    // The review worker may enter the RPC before the separate withdrawal commits.
    observer_until(|| coverage(&db) == (1, 11)).await;
    assert!(stable_snapshot(|| account.local_session_summaries(OWNER))
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        client.session_status().await.authorization,
        tinkle_sdk::SessionAuthorization::Active
    );
    sessions.released.notify_one();
    observer_until(|| coverage(&db) == (1, 12)).await;
    let latest = stable_snapshot(|| account.local_session_summaries(OWNER))
        .await
        .unwrap()
        .unwrap();
    assert!(latest.fresh);
    assert_eq!(latest.value.len(), 1);
    assert_eq!(latest.value[0].active_date, 10);
    client.stop().await;
}

#[path = "preference_writers.rs"]
mod preference_writers;

#[path = "account_reliability.rs"]
mod reliability;

#[path = "viewer_users.rs"]
mod viewer_users;

#[path = "account_restart.rs"]
mod restart;

#[path = "account_delivery.rs"]
mod delivery;
