//! Recipient projection tests, not live-notification or production admission evidence.
use super::*;
use p::update::Change;
use tinkle_sdk_storage::{
    directory::{DirectoryChange, DirectoryPeer},
    preferences::Value,
    updates::AccountWithdrawal,
};

const OWNER: &str = "user:42";
const UUID: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

fn hints() -> Vec<p::Update> {
    vec![
        Change::UserChanged(p::UserChanged { user_id: 7 }),
        Change::ContactsChanged(p::ContactsChanged {}),
        Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: 8,
            blocked: false,
        }),
        Change::PrivacyChanged(p::PrivacyChanged { kind: 4 }),
        Change::NotificationSettingsChanged(p::NotificationSettingsChanged { scopes: vec![2, 2] }),
        Change::ContentSettingsChanged(p::ContentSettingsChanged {}),
        Change::ProfilePhotosChanged(p::ProfilePhotosChanged { user_id: 42 }),
        Change::SessionChanged(p::SessionChanged {
            session_id: UUID.into(),
        }),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

fn binding(mut work: AccountWithdrawal) -> AccountWithdrawal {
    work.scope = "account".into();
    work.profile_deployment = "trust".into();
    work.enrollment = "enrollment".into();
    work
}

fn start(db: &Storage, id: i64) -> Pass {
    let pass = Pass {
        principal: OWNER.into(),
        id,
        incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
    };
    pass.begin(db).unwrap();
    pass
}

fn cut(db: &Storage, pass: &Pass) {
    for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(db, "recipient")
            .unwrap()
            .commit(db, transition, || true)
            .unwrap();
    }
}

fn seed(db: &Storage) {
    seed_scope(db, "account");
}

fn seed_scope(db: &Storage, scope: &str) {
    let key = db.directory_fence(OWNER, scope).unwrap();
    let key = db
        .commit_directory(key, DirectoryChange::Contacts(Some(vec![]), vec![7, 8]))
        .unwrap();
    let key = db
        .commit_directory(key, DirectoryChange::Saved(Some(vec![])))
        .unwrap();
    let key = db
        .commit_directory(key, DirectoryChange::Blocked(Some(vec![]), vec![]))
        .unwrap();
    db.commit_directory(
        key,
        DirectoryChange::Users(vec![
            DirectoryPeer {
                id: 7,
                basic: Some(vec![1]),
                extended: Some(vec![1]),
            },
            DirectoryPeer {
                id: 8,
                basic: Some(vec![2]),
                extended: Some(vec![2]),
            },
        ]),
    )
    .unwrap();
    let snap = db.preference_snapshot(OWNER, scope).unwrap();
    db.commit_preferences(
        &snap,
        "socket",
        &(1..=12)
            .map(|slot| Value {
                slot,
                payload: vec![1],
                gallery_revision: (slot == 11).then_some(9),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
}

async fn seed_recipient_scope(reader: &Client, db: &Storage, scope: &str) {
    // Serialize snapshot + commit with the actual session reviewer, without retiring its demand.
    let _checkpoint = reader.checkpoint_save.lock().await;
    seed_scope(db, scope);
}

// The automatic reviewer can advance the account-wide clock independently of a page.
async fn wait_for_session_summary(db: &Storage, scope: &str) {
    let mut wake = db.chat_wakes();
    loop {
        wake.borrow_and_update();
        let snapshot = db.preference_snapshot(OWNER, scope).unwrap();
        if snapshot.entry(12).unwrap().payload().is_some() {
            return;
        }
        wake.changed().await.unwrap();
    }
}

// Synthetic private-store adapter, not a native storage or restore qualification.
struct Store(Vec<u8>);
#[async_trait::async_trait]
impl crate::SecureEnrollmentStore for Store {
    async fn namespace_snapshot(
        &self,
    ) -> Result<Option<crate::EnrollmentNamespaceSnapshot>, crate::SecureStoreError> {
        Ok(Some(crate::EnrollmentNamespaceSnapshot {
            incarnation: "recipient-test".into(),
            revision: "1".into(),
            cleanup_pending: false,
            has_pending: false,
            active: Some(crate::SecretBlob::new(self.0.clone())),
        }))
    }
    async fn load_active(&self) -> Result<Option<crate::SecretBlob>, crate::SecureStoreError> {
        Ok(Some(crate::SecretBlob::new(self.0.clone())))
    }
    async fn load_operation(
        &self,
        _: &str,
    ) -> Result<Option<crate::SecretBlob>, crate::SecureStoreError> {
        Err(crate::SecureStoreError)
    }
    async fn commit(
        &self,
        _: crate::SecureWrite,
        _: &str,
        _: &crate::SecretBlob,
    ) -> Result<(), crate::SecureStoreError> {
        Err(crate::SecureStoreError)
    }
    async fn clear(&self) -> Result<(), crate::SecureStoreError> {
        Err(crate::SecureStoreError)
    }
}

fn protected_store(trust: &crate::ServerTrust) -> (Arc<Store>, p::DeviceEnrollmentStatus) {
    let status = p::DeviceEnrollmentStatus {
        operation_id: UUID.into(),
        session_id: UUID.into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        account_auth_epoch: 1,
        user_id: 42,
        scope: p::DeviceKeyScope::Account as i32,
        state: p::DeviceEnrollmentState::Active as i32,
        expires_at: Some(prost_types::Timestamp {
            seconds: 253_402_300_799,
            nanos: 0,
        }),
    };
    // Use the private-record format, not an invented authenticated network envelope.
    let mut bytes = b"TINKLE-ENROLL-1".to_vec();
    bytes.extend(UUID.as_bytes());
    bytes.extend([0x11; 32]);
    bytes.extend(trust.server_public_key);
    bytes.extend(trust.server_key_id.to_be_bytes());
    bytes.extend((trust.scope.len() as u16).to_be_bytes());
    bytes.extend(trust.scope.as_bytes());
    let metadata = status.encode_to_vec();
    bytes.extend((metadata.len() as u32).to_be_bytes());
    bytes.extend(metadata);
    bytes.extend([9; 32]);
    let blob = crate::SecretBlob::new(bytes.clone());
    assert_eq!(
        crate::enrollment::retained_metadata(&blob).unwrap().1,
        status
    );
    (Arc::new(Store(bytes)), status)
}

type Calls = tokio::sync::mpsc::Receiver<(
    syntra_core::proto::RpcRequest,
    tokio::sync::oneshot::Sender<Vec<u8>>,
)>;

async fn recipient_fixture(
    test: impl AsyncFnOnce(&Client, &Client, &Pass, &Storage, &Storage, &str, &mut Calls),
) {
    use crate::session_review_tests::support;
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    use tokio::sync::{mpsc, oneshot};
    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }
    timeout(Duration::from_secs(5), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recipient");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let observer = Storage::open(path.to_str().unwrap()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = support::config(listener.local_addr().unwrap());
        let (tx, mut calls) = mpsc::channel(2);
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    let tx = tx.clone();
                    async move {
                        let payload = match req.method.as_str() {
                            tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => {
                                p::GetSessionsResponse {
                                    sessions: vec![p::Session {
                                        id: UUID.into(),
                                        current: true,
                                        ..Default::default()
                                    }],
                                }
                                .encode_to_vec()
                            }
                            LIST_UPDATES => {
                                let (reply, wait) = oneshot::channel();
                                tx.send((req, reply)).await.unwrap();
                                wait.await.unwrap()
                            }
                            _ => panic!("unexpected retrieval: {}", req.method),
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
        });
        let trust = support::trust();
        let (store, status) = protected_store(&trust);
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            cfg,
            TrustSource::Returning {
                trust: trust.clone(),
                enrollment,
            },
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client.retirement.bind(trust, &status, store, false, false);
        client.arm_retirement_schedule().await;
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        let g = client.session_generation().unwrap();
        let reader = client
            .for_application_scope(client.reconcile_epoch(), g.source_revision)
            .for_session_generation(g);
        let pass = start(&db, 41);
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
        let scope = crate::client::self_profile::account_scope(&reader, 42)
            .await
            .unwrap();
        wait_for_session_summary(&db, &scope).await;
        seed_recipient_scope(&reader, &db, &scope).await;
        test(&client, &reader, &pass, &db, &observer, &scope, &mut calls).await;
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .expect("recipient fixture timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_and_active_enrollment_writers_fence_recipient_reads() {
    recipient_fixture(async |client, reader, pass, _, _, _, calls| {
        let review = client.enrollment_lock.read().await;
        assert_eq!(reader.check_owner_read(None).unwrap(), 42);
        let install = client.enrollment_lock.write();
        tokio::pin!(install);
        assert!(futures_util::poll!(&mut install).is_pending());
        assert!(matches!(
            reader.check_owner_read(None),
            Err(TinkleError::SecureStore)
        ));
        drop(review);
        let writer = install.await;
        assert!(matches!(
            reader.update_step(pass, true).await,
            Err(TinkleError::SecureStore)
        ));
        assert!(calls.is_empty());
        drop(writer);
        assert_eq!(reader.check_owner_read(None).unwrap(), 42);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_scope_rejects_cache_wipe_while_draining_withdrawals() {
    recipient_fixture(async |client, reader, _, _, observer, scope, _| {
        let generation = reader.bound_transfer_generation().unwrap();
        let profile = generation.profile.get().unwrap();
        assert_eq!(
            crate::client::self_profile::account_scope(client, 42)
                .await
                .unwrap(),
            scope
        );

        // Only pause this read, not the session review sharing the same checkpoint gate.
        let checked = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let account = crate::client::self_profile::ACCOUNT_SCOPE_HOLD.scope(
            (checked.clone(), resume.clone()),
            crate::client::self_profile::account_scope(client, 42),
        );
        tokio::pin!(account);
        tokio::select! {
            _ = checked.notified() => {},
            _ = &mut account => panic!("scope returned before the first cache check"),
        }
        let checkpoint = client.checkpoint_save.lock().await;
        crate::account_sync::retain_account(
            generation,
            &[],
            &[1],
            &tokio::runtime::Handle::current(),
        );
        assert!(!profile.withdrawals.settled());
        resume.notify_one();
        assert!(futures_util::poll!(&mut account).is_pending());
        observer.clear_principal(OWNER).unwrap();
        drop(checkpoint);

        assert!(account.await.is_err());
        assert!(profile.withdrawals.settled());
    })
    .await;
}

fn recipient_reply(updates: Vec<p::Update>, next: &[u8], partial: bool) -> Vec<u8> {
    let batch = p::UpdateBatch {
        updates,
        next_state: Some(p::UpdateState {
            checkpoint: next.to_vec().into(),
        }),
    };
    p::ListUpdatesResponse {
        result: Some(if partial {
            p::list_updates_response::Result::Partial(batch)
        } else {
            p::list_updates_response::Result::Complete(batch)
        }),
    }
    .encode_to_vec()
}

// A refused preflight won't send a request. Report it instead of waiting for the fixture timeout.
async fn exchange(
    step: impl std::future::Future<Output = Result<Step, TinkleError>>,
    reply: impl std::future::Future<Output = ()>,
) -> Result<Step, TinkleError> {
    tokio::pin!(step);
    tokio::select! {
        result = &mut step => panic!("ListUpdates finished before reply: {:?}", result.err()),
        () = reply => step.await,
    }
}

async fn caught_up_after_repair(
    reader: &Client,
    pass: &Pass,
    calls: &mut Calls,
    checkpoint: &[u8],
) {
    let step = exchange(reader.update_step(pass, true), async {
        let (req, reply) = timeout(Duration::from_secs(1), calls.recv())
            .await
            .expect("repaired blocked page must retry ListUpdates")
            .unwrap();
        assert_eq!(
            p::ListUpdatesRequest::decode(&*req.payload)
                .unwrap()
                .after_checkpoint
                .as_ref(),
            checkpoint
        );
        reply
            .send(
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::CaughtUp(p::UpdateState {
                        checkpoint: checkpoint.to_vec().into(),
                    })),
                }
                .encode_to_vec(),
            )
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipient_rpc_page_routes_all_eight_policies_and_mixed_safety_without_production_admission(
) {
    recipient_fixture(async |client, reader, pass, db, observer, scope, calls| {
        let stream = client.subscribe_account_revisions(42).await.unwrap();
        let before = stream.next().await.unwrap().unwrap();
        assert!(!client.committed_sync_enabled());
        let reply = |updates, next: &[u8]| {
            p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::Complete(p::UpdateBatch {
                    updates,
                    next_state: Some(p::UpdateState {
                        checkpoint: next.to_vec().into(),
                    }),
                })),
            }
            .encode_to_vec()
        };
        let step = exchange(reader.update_step(pass, true), async {
            let (req, send) = calls.recv().await.unwrap();
            assert_eq!(
                p::ListUpdatesRequest::decode(&*req.payload)
                    .unwrap()
                    .after_checkpoint
                    .as_ref(),
                b"cut"
            );
            assert_eq!(
                observer.directory_revision(OWNER, scope).unwrap(),
                before.directory
            );
            send.send(reply([hints(), hints()].concat(), b"next"))
                .unwrap();
        })
        .await;
        assert!(matches!(step, Ok(Step::Rescan)));
        let revision = stream.next().await.unwrap().unwrap();
        assert_eq!(revision.directory, before.directory + 1);
        assert!(revision.preferences > before.preferences);
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        assert!(observer
            .preference_snapshot(OWNER, scope)
            .unwrap()
            .entry(10)
            .unwrap()
            .payload()
            .is_none());
        // Keep the session review's read-side admission live across the next page.
        let review = client.enrollment_lock.read().await;
        let step = exchange(reader.update_step(pass, false), async {
            let (req, send) = calls.recv().await.unwrap();
            assert_eq!(
                p::ListUpdatesRequest::decode(&*req.payload)
                    .unwrap()
                    .after_checkpoint
                    .as_ref(),
                b"next"
            );
            send.send(reply(
                vec![
                    hints().remove(0),
                    p::Update {
                        change: Some(Change::ScheduledMessagesChanged(Default::default())),
                    },
                ],
                b"blocked",
            ))
            .unwrap();
        })
        .await;
        drop(review);
        assert!(matches!(step, Err(TinkleError::Codec(_))));
        let step = exchange(reader.update_step(pass, false), async {
            let (_, send) = calls.recv().await.unwrap();
            send.send(raw_page(33, &[8, 1])).unwrap();
        })
        .await;
        assert!(matches!(step, Err(TinkleError::Codec(_))));
        // Let the first page's SessionChanged repair commit before measuring the gallery.
        wait_for_session_summary(db, scope).await;
        // A foreign owner-only hint is not a peer-photo hint or an owner withdrawal.
        db.commit_preferences(
            &db.preference_snapshot(OWNER, scope).unwrap(),
            "repaired",
            &[Value {
                slot: 11,
                payload: vec![1],
                gallery_revision: Some(9),
            }],
        )
        .unwrap();
        let gallery_revision = observer.preference_revision(OWNER, scope).unwrap();
        let step = exchange(reader.update_step(pass, false), async {
            let (_, send) = calls.recv().await.unwrap();
            send.send(reply(
                vec![p::Update {
                    change: Some(Change::ProfilePhotosChanged(p::ProfilePhotosChanged {
                        user_id: 99,
                    })),
                }],
                b"wrong-owner",
            ))
            .unwrap();
        })
        .await;
        assert!(matches!(step, Err(TinkleError::Codec(_))));
        assert_eq!(
            observer.preference_revision(OWNER, scope).unwrap(),
            gallery_revision
        );
        assert!(observer
            .preference_snapshot(OWNER, scope)
            .unwrap()
            .entry(11)
            .unwrap()
            .payload()
            .is_some());
        let pos = reader.position(pass).await.unwrap();
        assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
        assert!(pos.account_repair(db).unwrap().0);
        assert!(reader.update_step(pass, true).await.is_err());
        seed_recipient_scope(reader, db, scope).await;
        caught_up_after_repair(reader, pass, calls, b"next").await;
        assert_eq!(
            reader
                .position(pass)
                .await
                .unwrap()
                .account_repair(db)
                .unwrap(),
            (false, false, false, false)
        );
        assert!(calls.is_empty());
        assert!(!client.committed_sync_enabled());
        assert!(db.load_journal(OWNER, "target:user:7").unwrap().is_none());
        stream.stop();
    })
    .await;
}

fn positive_message(target: &str, id: i64) -> p::Message {
    p::Message {
        target: Some(parse_target_key(target).unwrap()),
        from_id: 42,
        message_id: id,
        accept_seq: Some(id),
        body_revision: Some(1),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipient_account_negatives_survive_quarantine_hydration_race_before_repair_and_retry() {
    recipient_fixture(async |client, reader, pass, db, observer, scope, calls| {
        let denied = "target:room:8";
        let raced = "target:room:99";
        let positive = "target:user:55";
        db.save_journal(OWNER, denied, 91).unwrap();
        let before = db.capture_dialog_scope(OWNER).unwrap();
        let step = exchange(reader.update_step(pass, true), async {
            let (req, send) = calls.recv().await.unwrap();
            assert_eq!(
                p::ListUpdatesRequest::decode(&*req.payload)
                    .unwrap()
                    .after_checkpoint
                    .as_ref(),
                b"cut"
            );
            let proof = db.capture_message_scope(OWNER, raced).unwrap();
            let ops =
                crate::cache_projector::project_message_to_ops(raced, &positive_message(raced, 17))
                    .unwrap();
            db.hydrate_messages_fenced(OWNER, raced, &ops, &proof)
                .unwrap();
            assert_ne!(db.capture_dialog_scope(OWNER).unwrap(), before);
            let mut updates = hints();
            updates.push(p::Update {
                change: Some(Change::ConversationAccessChanged(
                    p::ConversationAccessChanged {
                        target: Some(parse_target_key(denied).unwrap()),
                    },
                )),
            });
            updates.push(p::Update {
                change: Some(Change::MessageAdded(p::MessageAdded {
                    message: Some(positive_message(positive, 18)),
                })),
            });
            send.send(recipient_reply(updates, b"must-not-advance", false))
                .unwrap();
        })
        .await;
        assert!(matches!(step, Err(TinkleError::Codec(_))));
        assert!(!db.stream_state(OWNER, denied).unwrap().valid);
        assert_eq!(db.load_journal(OWNER, denied).unwrap(), Some(91));
        assert_eq!(db.cached_message_ids(OWNER, raced).unwrap(), [17]);
        assert!(db.cached_message_ids(OWNER, positive).unwrap().is_empty());
        assert!(observer
            .directory_lists(&observer.directory_fence(OWNER, scope).unwrap())
            .unwrap()
            .contacts
            .is_none());
        assert!(observer
            .preference_snapshot(OWNER, scope)
            .unwrap()
            .entry(10)
            .unwrap()
            .payload()
            .is_none());
        let pos = reader.position(pass).await.unwrap();
        assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
        assert_eq!(pos.account_repair(db).unwrap(), (true, true, false, true));
        assert!(reader.update_step(pass, true).await.is_err());
        seed_recipient_scope(reader, db, scope).await;
        caught_up_after_repair(reader, pass, calls, b"cut").await;
        assert!(!client.committed_sync_enabled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recipient_account_negatives_survive_nonadvancing_partial_before_repair_and_retry() {
    for partial in [true, false] {
        recipient_fixture(async |client, reader, pass, db, observer, scope, calls| {
            let positive = "target:user:55";
            db.save_journal(OWNER, positive, 91).unwrap();
            let step = exchange(reader.update_step(pass, true), async {
                let (_, send) = calls.recv().await.unwrap();
                let mut updates = hints();
                updates.push(p::Update {
                    change: Some(Change::MessageAdded(p::MessageAdded {
                        message: Some(positive_message(positive, 18)),
                    })),
                });
                send.send(recipient_reply(updates, b"cut", partial))
                    .unwrap();
            })
            .await;
            assert!(matches!(step, Err(TinkleError::Codec(_))));
            assert!(db.cached_message_ids(OWNER, positive).unwrap().is_empty());
            assert_eq!(db.load_journal(OWNER, positive).unwrap(), Some(91));
            assert!(observer
                .directory_lists(&observer.directory_fence(OWNER, scope).unwrap())
                .unwrap()
                .contacts
                .is_none());
            assert!(observer
                .preference_snapshot(OWNER, scope)
                .unwrap()
                .entry(10)
                .unwrap()
                .payload()
                .is_none());
            let pos = reader.position(pass).await.unwrap();
            assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
            assert_eq!(pos.account_repair(db).unwrap(), (true, true, false, true));
            assert!(reader.update_step(pass, true).await.is_err());
            seed_recipient_scope(reader, db, scope).await;
            caught_up_after_repair(reader, pass, calls, b"cut").await;
            assert!(!client.committed_sync_enabled());
        })
        .await;
    }
}

#[test]
fn all_eight_recipient_dispositions_are_negative_scoped_and_coalesced() {
    let expected = [
        (false, false, vec![7], vec![]),
        (true, false, vec![], vec![]),
        (false, true, vec![8], vec![]),
        (false, false, vec![], vec![4]),
        (false, false, vec![], vec![8]),
        (false, false, vec![], vec![10]),
        (false, false, vec![], vec![11]),
        (false, false, vec![], vec![12]),
    ];
    for (hint, (contacts, blocked, users, slots)) in hints().into_iter().zip(expected) {
        let (work, valid) = account_withdrawal(42, &[hint.clone(), hint.clone()]);
        assert!(valid);
        assert_eq!(work.contacts, contacts);
        assert_eq!(work.blocked, blocked);
        assert_eq!(work.users.into_iter().collect::<Vec<_>>(), users);
        assert_eq!(work.slots.into_iter().collect::<Vec<_>>(), slots);
        let mut page = Page::new(OWNER.into());
        page.project(hint.change.unwrap(), "source").unwrap();
        assert!(page.applied.messages.is_empty() && page.applied.accepted.is_none());
    }
    let (work, valid) = account_withdrawal(42, &hints());
    assert!(valid && work.all_users && !work.profile);
    let (work, valid) = account_withdrawal(
        42,
        &[p::Update {
            change: Some(Change::UserChanged(p::UserChanged { user_id: 42 })),
        }],
    );
    assert!(valid && work.profile && work.users.is_empty());
}

#[test]
fn recipient_account_progress_withdrawal_and_repair_roll_back_and_publish_after_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let observer = Storage::open(path.to_str().unwrap()).unwrap();
    let pass = start(&db, 1);
    cut(&db, &pass);
    seed(&db);
    db.save_journal(OWNER, "target:user:7", 91).unwrap();
    let before = observer.directory_revision(OWNER, "account").unwrap();
    let applied = Applied {
        account: Some(binding(account_withdrawal(42, &hints()).0)),
        ..Default::default()
    };
    let pos = pass.position(&db, "recipient").unwrap();
    let mut wake = db.chat_wakes();
    let page = || Transition::Page {
        next: b"next",
        partial: true,
        applied: &applied,
    };
    assert!(pos
        .commit(&db, page(), || {
            assert!(!wake.has_changed().unwrap());
            assert_eq!(
                observer.directory_revision(OWNER, "account").unwrap(),
                before
            );
            assert!(observer
                .preference_snapshot(OWNER, "account")
                .unwrap()
                .entry(10)
                .unwrap()
                .payload()
                .is_some());
            false
        })
        .is_err());
    wake.borrow_and_update();
    assert_eq!(
        observer.directory_revision(OWNER, "account").unwrap(),
        before
    );
    assert_eq!(
        pass.position(&db, "recipient")
            .unwrap()
            .account_repair(&db)
            .unwrap(),
        (false, false, false, false)
    );
    pos.commit(&db, page(), || {
        assert!(!wake.has_changed().unwrap());
        true
    })
    .unwrap();
    assert!(wake.has_changed().unwrap());
    let key = observer.directory_fence(OWNER, "account").unwrap();
    assert_eq!(key.revision(), before + 1);
    assert!(observer.directory_lists(&key).unwrap().contacts.is_none());
    assert!(observer
        .directory_peers(&key, &[7, 8])
        .unwrap()
        .iter()
        .all(|r| r.basic.is_none() && r.extended.is_none()));
    let snap = observer.preference_snapshot(OWNER, "account").unwrap();
    for slot in [4, 8, 10, 11, 12] {
        assert!(snap.entry(slot).unwrap().payload().is_none());
    }
    for slot in [1, 2, 3, 5, 6, 7, 9] {
        assert!(snap.entry(slot).unwrap().payload().is_some());
    }
    let next = pass.position(&db, "recipient").unwrap();
    assert_eq!(next.checkpoint(), Some(b"next".as_slice()));
    assert!(next.pending() == Pending::Refresh && next.partial());
    assert!(next.commit(&db, Transition::Scanned, || true).is_err());
    assert!(pos.commit(&db, page(), || true).is_err());
    assert_eq!(db.load_journal(OWNER, "target:user:7").unwrap(), Some(91));
}

#[test]
fn mixed_unsupported_and_invalid_owner_hints_withdraw_only_valid_siblings_at_old_progress() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db, 1);
    cut(&db, &pass);
    seed(&db);
    let mut changes = hints();
    changes.push(p::Update {
        change: Some(Change::ScheduledMessagesChanged(Default::default())),
    });
    // Wrong-owner gallery and malformed session selectors cannot affect somebody else.
    changes.push(p::Update {
        change: Some(Change::ProfilePhotosChanged(p::ProfilePhotosChanged {
            user_id: 99,
        })),
    });
    changes.push(p::Update {
        change: Some(Change::SessionChanged(p::SessionChanged {
            session_id: "bad".into(),
        })),
    });
    let (work, valid) = account_withdrawal(42, &changes);
    assert!(!valid);
    let pos = pass.position(&db, "recipient").unwrap();
    let stale = pass.position(&db, "recipient").unwrap();
    assert!(pos
        .withdraw_account(&db, &binding(work.clone()), || false)
        .is_err());
    assert!(db
        .directory_lists(&db.directory_fence(OWNER, "account").unwrap())
        .unwrap()
        .contacts
        .is_some());
    let pos = pass
        .position(&db, "recipient")
        .unwrap()
        .withdraw_account(&db, &binding(work), || true)
        .unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    assert_eq!(pos.account_repair(&db).unwrap(), (true, true, false, true));
    assert!(pos.commit(&db, Transition::Scanned, || true).is_err());
    assert!(stale
        .commit(
            &db,
            Transition::Page {
                next: b"bypass",
                partial: false,
                applied: &Applied::default()
            },
            || true
        )
        .is_err());
    assert!(db
        .directory_lists(&db.directory_fence(OWNER, "account").unwrap())
        .unwrap()
        .contacts
        .is_none());
    let foreign = db.preference_snapshot("user:99", "account").unwrap();
    assert_eq!(foreign.revision(), 0);
    assert!(db.load_journal(OWNER, "target:user:8").unwrap().is_none());
}

fn raw_page(tag: u32, body: &[u8]) -> Vec<u8> {
    let sibling = hints().remove(0).encode_to_vec();
    let mut update = Vec::new();
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut update);
    prost::encoding::encode_varint(body.len() as u64, &mut update);
    update.extend(body);
    let mut batch = vec![];
    for raw in [sibling, update] {
        batch.push(10);
        prost::encoding::encode_varint(raw.len() as u64, &mut batch);
        batch.extend(raw);
    }
    let state = p::UpdateState {
        checkpoint: b"next".as_slice().into(),
    }
    .encode_to_vec();
    batch.push(18);
    prost::encoding::encode_varint(state.len() as u64, &mut batch);
    batch.extend(state);
    let mut wire = vec![18];
    prost::encoding::encode_varint(batch.len() as u64, &mut wire);
    wire.extend(batch);
    wire
}

#[test]
fn malformed_account_leaves_cannot_hide_valid_withdrawals_or_move_progress() {
    for (tag, body) in [
        (28, vec![8, 7, 8, 8]),
        (29, vec![8, 1]),
        (30, vec![8, 7, 16, 2]),
        (31, vec![8, 99]),
        (32, vec![10, 1, 0xff]),
        (33, vec![8, 1]),
        (34, vec![8, 42, 8, 99]),
        (35, vec![10, 1, 0xff]),
    ] {
        let p::list_updates_response::Result::Complete(batch) =
            decode(&raw_page(tag, &body)).unwrap()
        else {
            panic!()
        };
        assert!(batch.updates[1].change.is_none(), "tag {tag}");
        let (work, valid) = account_withdrawal(42, &batch.updates);
        assert!(!valid);
        assert_eq!(work.users.into_iter().collect::<Vec<_>>(), [7]);
        assert!(work.slots.is_empty() && !work.profile);
    }
    for changes in [
        vec![Change::PrivacyChanged(p::PrivacyChanged { kind: 0 })],
        vec![Change::NotificationSettingsChanged(
            p::NotificationSettingsChanged { scopes: vec![99] },
        )],
        vec![Change::ProfilePhotosChanged(p::ProfilePhotosChanged {
            user_id: 7,
        })],
        vec![Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: 42,
            blocked: true,
        })],
    ] {
        let updates: Vec<_> = changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect();
        let (work, valid) = account_withdrawal(42, &updates);
        assert!(!valid && work.is_empty());
    }
    let (all, valid) = account_withdrawal(
        42,
        &[p::Update {
            change: Some(Change::NotificationSettingsChanged(Default::default())),
        }],
    );
    assert!(valid);
    assert_eq!(all.slots.into_iter().collect::<Vec<_>>(), [7, 8, 9]);
}
