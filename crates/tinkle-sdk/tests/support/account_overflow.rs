//! Overflow the live runtime queue after encrypted admission, before the pump can drain it.
use super::{removed, support, Client, HostHandle, Kind, TcpListener, TrustSource, WAIT};
use crate::{
    AccountRevision, EnrollmentNamespaceSnapshot, LocalUser, NotificationCategory, SecretBlob,
    SecureEnrollmentStore, SecureStoreError, SecureWrite, SessionAuthorization, Storage,
};
use prost::Message;
use rusqlite::OptionalExtension;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::{methods as rpc, proto as p};
use tokio::{sync::Notify, time::timeout};

#[path = "../../src/updates/worker_tests.rs"]
mod recipient_workers;

type Intercept = tokio::sync::mpsc::UnboundedSender<(
    syntra_core::proto::RpcRequest,
    tokio::sync::oneshot::Sender<Option<Vec<u8>>>,
)>;

const OWNER: i64 = 42;
const PEER: i64 = 77;
const JOURNAL: &str = "target:user:77";

// The immutable ACTIVE vector is checked against the private encoder in enrollment tests.
struct Active(SecretBlob);

impl Active {
    fn fixture() -> Arc<Self> {
        let hex = include_str!("../fixtures/enrollment-active-record.hex").trim();
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        Arc::new(Self(SecretBlob::new(bytes)))
    }
}

#[async_trait::async_trait]
impl SecureEnrollmentStore for Active {
    async fn namespace_snapshot(
        &self,
    ) -> Result<Option<EnrollmentNamespaceSnapshot>, SecureStoreError> {
        Ok(Some(EnrollmentNamespaceSnapshot {
            incarnation: "overflow".into(),
            revision: "1".into(),
            active: self.load_active().await?,
            cleanup_pending: false,
            has_pending: false,
        }))
    }
    async fn begin_restore(
        &self,
        incarnation: &str,
        revision: &str,
        active: &SecretBlob,
        _: &str,
    ) -> Result<bool, SecureStoreError> {
        Ok(incarnation == "overflow"
            && revision == "1"
            && active.expose_secret() == self.0.expose_secret())
    }
    async fn end_restore(&self, _: &str) -> Result<(), SecureStoreError> {
        Ok(())
    }
    async fn load_active(&self) -> Result<Option<SecretBlob>, SecureStoreError> {
        Ok(Some(SecretBlob::new(self.0.expose_secret().to_vec())))
    }
    async fn load_operation(&self, _: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
        Ok(None)
    }
    async fn commit(
        &self,
        _: SecureWrite,
        _: &str,
        _: &SecretBlob,
    ) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }
    async fn clear(&self) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }
}

#[derive(Default)]
struct Peer {
    reads: AtomicUsize,
    reviews: AtomicUsize,
    review_entered: Notify,
    release_review: Notify,
}

impl sc::KeyStore for Peer {
    fn lookup(&self, context: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        if context.handle == [8; 8] && context.epoch == 1 {
            Ok(sc::Secret32::new([0x22; 32]))
        } else {
            Err(sc::Error::Authentication)
        }
    }
}

impl Peer {
    async fn reply(&self, method: &str, bytes: &[u8], updated: bool) -> Vec<u8> {
        use rpc::{accountservice as account, contactsservice as contacts, usersservice as users};
        if method == rpc::connectionservice::KEEP_ALIVE {
            return p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(bytes).unwrap().sequence,
            }
            .encode_to_vec();
        }
        if method == account::GET_SESSIONS {
            // Session review runs even with foreground retrieval off. Hold its repair
            // so the private session slot cannot be refilled before inspection.
            let review = self.reviews.fetch_add(1, Ordering::SeqCst);
            if updated && review == 1 {
                self.review_entered.notify_one();
                timeout(WAIT, self.release_review.notified()).await.unwrap();
            }
            return p::GetSessionsResponse {
                sessions: vec![p::Session {
                    id: "22222222-2222-4222-8222-222222222222".into(),
                    current: true,
                    active_date: review as i64 + 1,
                    ..Default::default()
                }],
            }
            .encode_to_vec();
        }
        if let Some(reply) = crate::client::cloud::empty_foreground_reply(method, bytes) {
            return reply;
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        let name = if updated { "Ren" } else { "Ari" };
        match method {
            contacts::GET_CONTACTS => p::GetContactsResponse {
                saved_count: 1,
                contacts: vec![p::Contact {
                    user_id: PEER,
                    first_name: name.into(),
                    phone: "+12025550123".into(),
                    custom_id: "001".into(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            users::GET_USERS => {
                let inputs = p::GetUsersRequest::decode(bytes).unwrap().users;
                assert_eq!(inputs.len(), 1);
                assert_eq!(inputs[0].user_id, PEER);
                p::GetUsersResponse {
                    users: vec![p::User {
                        user_type: Some(p::user::UserType::Data(p::user::UserData {
                            id: PEER,
                            name: Some(name.into()),
                            ..Default::default()
                        })),
                    }],
                }
                .encode_to_vec()
            }
            users::GET_USER_COMPLETE => {
                let id = p::GetUserCompleteRequest::decode(bytes).unwrap().user_id;
                let name = match id {
                    OWNER if updated => "Updated",
                    OWNER => "Owner",
                    PEER => name,
                    _ => panic!("unexpected user"),
                };
                p::GetUserCompleteResponse {
                    id,
                    phone_number: (id == OWNER).then(|| "+12025550148".into()),
                    name: Some(name.into()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            account::GET_PRIVACY => p::GetPrivacyResponse {
                setting: Some(p::PrivacySetting {
                    kind: p::GetPrivacyRequest::decode(bytes).unwrap().kind,
                    allow_value: crate::PrivacyAudience::Contacts as i32,
                    rules: vec![],
                }),
            }
            .encode_to_vec(),
            account::GET_NOTIFICATION_SETTINGS => p::GetNotificationSettingsResponse {
                settings: vec![p::NotificationSetting {
                    scope: NotificationCategory::Users as i32,
                    preview: Some(updated),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            account::GET_CONTENT_SETTINGS => p::GetContentSettingsResponse {
                settings: Some(Default::default()),
            }
            .encode_to_vec(),
            account::GET_PROFILE_PHOTOS => p::GetProfilePhotosResponse {
                gallery_revision: Some(1),
                selected_photo_id: Some(0),
                photos: vec![],
            }
            .encode_to_vec(),
            rpc::boostsservice::GET_BOOST_CONFIGURATION => p::GetBoostConfigurationResponse {
                extra_shared_pins: 2,
            }
            .encode_to_vec(),
            rpc::helpservice::GET_CONFIG => p::GetConfigResponse {
                expires: 300,
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::helpservice::GET_APP_CONFIG => p::GetAppConfigResponse {
                hash: 1,
                config: Some(Default::default()),
            }
            .encode_to_vec(),
            rpc::helpservice::GET_UPDATE_INFO
            | rpc::helpservice::GET_COUNTRY_LIST
            | rpc::helpservice::GET_TIMEZONE_LIST
            | rpc::helpservice::GET_SUPPORT
            | rpc::helpservice::GET_INVITE_TEXT
            | rpc::helpservice::GET_TERMS_OF_SERVICE_UPDATE
            | contacts::GET_SAVED
            | contacts::GET_BLOCKED
            | rpc::messagesservice::GET_DIALOGS
            | rpc::messagesservice::GET_RECENT_REACTIONS
            | rpc::messagesservice::GET_UNREAD_MENTIONS
            | rpc::channelsservice::GET_CHANNEL_MESSAGES => vec![],
            _ => panic!("unexpected RPC: {method}"),
        }
    }
}

async fn restore(path: &str, store: Arc<Active>, updated: bool) -> (Client, HostHandle, Arc<Peer>) {
    restore_intercepted(path, store, updated, None).await
}

async fn restore_intercepted(
    path: &str,
    store: Arc<Active>,
    updated: bool,
    intercept: Option<Intercept>,
) -> (Client, HostHandle, Arc<Peer>) {
    let (trust, status) = crate::enrollment::retained_metadata(&store.0).unwrap();
    let peer = Arc::new(Peer::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = support::config(listener.local_addr().unwrap());
    config.connection.notification_capacity = 1;
    let client = Client::new_sqlite(
        config,
        TrustSource::Bootstrap(trust.clone()),
        Arc::new(Storage::open(path).unwrap()),
    );
    let accept = async |mode| {
        let security = sc::ServerConfig {
            mode,
            carrier: sc::Carrier::Tcp,
            server_key_id: trust.server_key_id,
            scope: trust.scope.as_bytes().to_vec(),
            private_key: sc::Secret32::new([0x33; 32]),
            store: Some(peer.clone()),
        };
        let peer = peer.clone();
        let intercept = intercept.clone();
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let peer = peer.clone();
                let intercept = intercept.clone();
                async move {
                    let payload = if mode == sc::Mode::Bootstrap {
                        assert_eq!(req.method, rpc::authservice::GET_ENROLLMENT_DISPOSITION);
                        p::GetEnrollmentDispositionResponse {
                            reference: p::GetEnrollmentDispositionRequest::decode(
                                req.payload.as_slice(),
                            )
                            .unwrap()
                            .reference,
                            disposition: p::DeviceEnrollmentDisposition::Unknown as i32,
                        }
                        .encode_to_vec()
                    } else {
                        let override_reply = if let Some(intercept) = intercept {
                            let (reply, wait) = tokio::sync::oneshot::channel();
                            intercept.send((req.clone(), reply)).unwrap();
                            wait.await.unwrap_or_default()
                        } else {
                            None
                        };
                        match override_reply {
                            Some(bytes) => bytes,
                            None => peer.reply(&req.method, &req.payload, updated).await,
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(Outcome::Payload(payload)),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    };
    let (installed, (probe, host)) = timeout(WAIT, async {
        tokio::join!(client.restore_active_enrollment(store), async {
            (
                accept(sc::Mode::Bootstrap).await,
                accept(sc::Mode::Returning).await,
            )
        })
    })
    .await
    .unwrap();
    assert!(installed.unwrap() == status);
    probe.close().await;
    (client, host, peer)
}

// One independent snapshot of the clocks, profile, five directory fields and twelve slots.
fn committed(db: &rusqlite::Connection) -> Option<(i64, AccountRevision, bool, i64, i64)> {
    db.query_row(
        "SELECT s.revision, d.revision, max(p.revision), s.phone IS NOT NULL,
                (d.contacts IS NOT NULL) + (d.saved IS NOT NULL) + (d.blocked IS NOT NULL) +
                (u.basic IS NOT NULL) + (u.extended IS NOT NULL), count(p.payload)
         FROM self_profile_v1 s JOIN directory_v1 d USING(principal)
         JOIN directory_v1 u USING(principal,scope)
         JOIN account_preferences_v1 p USING(principal,scope)
         WHERE s.principal='user:42' AND d.user_id=0 AND u.user_id=77
         GROUP BY s.revision,d.revision HAVING count(*)=12",
        [],
        |r| {
            let revision = AccountRevision {
                directory: r.get(1)?,
                preferences: r.get(2)?,
            };
            Ok((r.get(0)?, revision, r.get(3)?, r.get(4)?, r.get(5)?))
        },
    )
    .optional()
    .unwrap()
}

async fn populate(client: &Client, db: &rusqlite::Connection) -> (i64, AccountRevision) {
    let mut wakes = client.sqlite_storage().unwrap().chat_wakes();
    client.start_foreground_sync().await.unwrap();
    timeout(WAIT, async {
        loop {
            wakes.borrow_and_update();
            if let Some((profile, account, true, 5, 12)) = committed(db) {
                return (profile, account);
            }
            wakes.changed().await.unwrap();
        }
    })
    .await
    .expect("account projections did not commit")
}

#[tokio::test(flavor = "current_thread")]
async fn paused_reply_producer_cannot_certify_clean_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let (client, host, _) = restore(path, store, false).await;
    let db = rusqlite::Connection::open(path).unwrap();
    populate(&client, &db).await;
    let generation = client.session_generation().unwrap();
    // Same guard held by a caller-owned response through final hint publication.
    let producer = client.account_producer().unwrap().unwrap();
    client.stop().await;
    let armed = || {
        db.query_row("SELECT count(*) FROM account_runtime_v1", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(armed(), 1);
    let gate = client.checkpoint_save.lock().await;
    generation.profile_hint(&[p::Update {
        change: Some(p::update::Change::UserChanged(p::UserChanged {
            user_id: OWNER,
        })),
    }]);
    drop(producer);
    assert_eq!(
        armed(),
        1,
        "completion cannot retroactively disarm a stopped interval"
    );
    drop(gate);
    timeout(WAIT, client.stop()).await.unwrap();
    host.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn queued_reply_after_drain_cannot_remove_the_crash_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let (client, host, _) = restore(path, Active::fixture(), false).await;
    let db = rusqlite::Connection::open(path).unwrap();
    populate(&client, &db).await;
    let generation = client.session_generation().unwrap();
    let profile = generation.profile.get().unwrap();
    let producer = client.account_producer().unwrap().unwrap();
    let gate = client.checkpoint_save.lock().await;
    let stopped = client.clone();
    let stop = tokio::spawn(async move { stopped.stop().await });
    timeout(WAIT, profile.finalizing.notified()).await.unwrap();
    // A peer hint does not change the self-profile counter checked by finalization.
    generation.profile_hint(&[p::Update {
        change: Some(p::update::Change::UserChanged(p::UserChanged {
            user_id: PEER,
        })),
    }]);
    drop(producer);
    assert!(!profile.withdrawals.settled());
    drop(gate);
    timeout(WAIT, stop).await.unwrap().unwrap();
    let armed: i64 = db
        .query_row("SELECT count(*) FROM account_runtime_v1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        armed, 1,
        "a newly queued negative writer must prevent clean certification"
    );
    timeout(WAIT, profile.withdrawals.ready())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed(&db).unwrap().3, 3);
    host.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn disconnect_preserves_taken_and_queued_withdrawals_but_never_crosses_a_wipe() {
    use p::update::Change;
    for wipe in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let path = path.to_str().unwrap();
        let store = Active::fixture();
        let (writer, host, _) = restore(path, store.clone(), false).await;
        let db = rusqlite::Connection::open(path).unwrap();
        let (profile, seed) = populate(&writer, &db).await;
        writer.stop().await;
        host.close().await;
        drop(writer);

        let (client, host, peer) = restore(path, store, true).await;
        let revisions = client.subscribe_account_revisions(OWNER).await.unwrap();
        let before = timeout(WAIT, async {
            loop {
                let now = revisions.next().await.unwrap().unwrap();
                if now.preferences > seed.preferences {
                    break now;
                }
            }
        })
        .await
        .unwrap();
        let generation = client.session_generation().unwrap();
        let gate = client.checkpoint_save.lock().await;
        let hint = |change| p::Update {
            change: Some(change),
        };
        generation.profile_hint(&[
            hint(Change::UserChanged(p::UserChanged { user_id: PEER })),
            hint(Change::ContentSettingsChanged(Default::default())),
        ]);
        // Observe dequeue while the commit gate still excludes both transactions.
        timeout(WAIT, async {
            while !generation.account_updates.queues_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        generation.profile_hint(&[hint(Change::NotificationSettingsChanged(
            p::NotificationSettingsChanged {
                scopes: vec![NotificationCategory::Users as i32],
            },
        ))]);
        timeout(WAIT, client.suspend()).await.unwrap();
        assert_eq!(committed(&db), Some((profile, before, true, 5, 12)));
        if wipe {
            Storage::open(path)
                .unwrap()
                .clear_principal("user:42")
                .unwrap();
        }
        drop(gate);
        timeout(WAIT, client.stop()).await.unwrap();
        // A cancelled scan can return its peer batch even after the first drain.
        generation.account_updates.retry_peers(&[PEER + 1]);
        timeout(WAIT, generation.profile.get().unwrap().withdrawals.ready())
            .await
            .unwrap()
            .unwrap();
        host.close().await;
        assert_eq!(peer.reads.load(Ordering::SeqCst), 0);
        let reopened = rusqlite::Connection::open(path).unwrap();
        if wipe {
            let rows: i64 = reopened
                .query_row(
                    "SELECT (SELECT count(*) FROM directory_v1) +
                        (SELECT count(*) FROM account_preferences_v1)",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(rows, 0);
        } else {
            let (current, after, visible, directory, slots) = committed(&reopened).unwrap();
            assert_eq!((current, visible, directory, slots), (profile, true, 3, 10));
            assert!(after.directory > before.directory && after.preferences > before.preferences);
            let cleared: i64 = reopened
                .query_row(
                    "SELECT count(*) FROM account_preferences_v1
                 WHERE slot IN (7,10) AND payload IS NULL",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(cleared, 2);
            let pending: i64 = reopened
                .query_row(
                    "SELECT count(*) FROM directory_v1
                 WHERE user_id IN (77,78) AND basic IS NULL AND extended IS NULL",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(pending, 2);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn transport_overflow_withdraws_committed_account_until_authorized_refresh() {
    use syntra_core::proto::Notification;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let (writer, host, _) = restore(path, store.clone(), false).await;
    let db = rusqlite::Connection::open(path).unwrap();
    let (seed_profile, seed) = populate(&writer, &db).await;
    writer.stop().await;
    host.close().await;
    writer
        .sqlite_storage()
        .unwrap()
        .save_checkpoint("user:42", JOURNAL, 17)
        .unwrap();
    drop(writer);

    let (client, host, peer) = restore(path, store, true).await;
    assert_eq!(client.target_cursor(JOURNAL).await, Some(17));
    let account = client.account();
    let revisions = client.subscribe_account_revisions(OWNER).await.unwrap();
    let profiles = account.subscribe_self_profile().await.unwrap();
    let profile = async || {
        timeout(WAIT, profiles.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    };
    // The two domains commit independently; a pull can coalesce either or both.
    let observe = async |directory, preferences| {
        timeout(WAIT, async {
            loop {
                let now = revisions.next().await.unwrap().unwrap();
                if now.directory >= directory && now.preferences >= preferences {
                    return now;
                }
            }
        })
        .await
        .expect("account revisions did not advance")
    };
    let initial = profile().await;
    assert_eq!(initial, seed_profile);
    // Wait for startup review to commit its own slot before attributing any change to loss.
    let before = observe(seed.directory, seed.preferences + 1).await;
    assert_eq!(before.directory, seed.directory);
    assert_eq!(committed(&db), Some((initial, before, true, 5, 12)));
    let preview = async || {
        account
            .local_notification_preference(OWNER, NotificationCategory::Users)
            .await
            .unwrap()
    };
    let owner = async || account.local_self_profile().await.unwrap();
    let user = async || client.local_user_profile(OWNER, PEER).await.unwrap();
    assert_eq!(owner().await.unwrap().display_name, "Owner");
    assert!(
        matches!(user().await, LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ari"))
    );
    assert_eq!(preview().await.unwrap().value.preview, Some(false));
    assert!(!client.foreground_sync_enabled());

    let (conn, _) = client.live_conn().await.unwrap();
    let version = client.version().await.unwrap();
    let generation = client.session_generation().unwrap();
    let barrier = client
        .watch_publication_invalidation(OWNER, Kind::Daily, 1)
        .unwrap();
    host.host.notify(removed(1)).await.unwrap();
    timeout(WAIT, barrier).await.unwrap();
    assert_eq!(conn.notification_loss(), (0, 0));
    assert_eq!(committed(&db), Some((initial, before, true, 5, 12)));

    // Neither leaf targets account state. Ingest both at the decrypted-frame boundary
    // in one poll, so the pump cannot run between the successful send and the drop.
    let lost = removed(200);
    let bytes = lost.len() as u64;
    tokio::task::unconstrained(async {
        for payload in [removed(1), lost] {
            let frame = Frame {
                version,
                request_id: 0,
                body: Some(frame::Body::Notification(Notification { payload })),
            };
            conn.ingest(&frame.encode_to_vec()).await;
        }
    })
    .await;
    assert_eq!(conn.notification_loss(), (1, bytes));
    timeout(WAIT, peer.review_entered.notified())
        .await
        .expect("no review after overflow");
    let cleared = profile().await;
    let withdrawn = observe(before.directory + 1, before.preferences + 1).await;
    assert!(cleared > initial);
    assert_eq!(committed(&db), Some((cleared, withdrawn, false, 0, 0)));
    assert!(owner().await.is_none());
    assert!(matches!(user().await, LocalUser::Unknown { user_id: PEER }));
    assert!(client
        .local_contacts(OWNER, String::new(), 0, 10)
        .await
        .unwrap()
        .is_none());
    assert_eq!(client.local_is_blocked(OWNER, PEER).await.unwrap(), None);
    assert!(preview().await.is_none());
    assert!(account
        .local_session_summaries(OWNER)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        client.session_status().await.authorization,
        SessionAuthorization::Active
    );
    assert_eq!(peer.reads.load(Ordering::SeqCst), 0);
    assert_eq!(peer.reviews.load(Ordering::SeqCst), 2);
    assert_eq!(client.target_cursor(JOURNAL).await, Some(17));

    peer.release_review.notify_one();
    let recovered = populate(&client, &db).await;
    let refreshed = profile().await;
    let repaired = observe(withdrawn.directory + 1, withdrawn.preferences + 1).await;
    assert!(refreshed > cleared);
    assert_eq!(recovered, (refreshed, repaired));
    assert_eq!(owner().await.unwrap().display_name, "Updated");
    assert!(
        matches!(user().await, LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ren"))
    );
    let current = preview().await.unwrap();
    assert!(current.fresh);
    assert_eq!(current.value.preview, Some(true));
    let sessions = account
        .local_session_summaries(OWNER)
        .await
        .unwrap()
        .unwrap();
    assert!(sessions.fresh);
    assert_eq!(sessions.value[0].active_date, 2);
    assert_eq!(client.target_cursor(JOURNAL).await, Some(17));
    assert!(client.is_connected().await);
    assert!(Arc::ptr_eq(
        &generation,
        &client.session_generation().unwrap()
    ));
    profiles.stop();
    revisions.stop();
    client.stop().await;
    host.close().await;
}
