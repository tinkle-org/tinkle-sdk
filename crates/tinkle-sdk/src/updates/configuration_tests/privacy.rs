//! The owner rule and a peer's disclosure have different authorities.
use super::*;
use crate::{LocalUser, PrivacyAudience, PrivacyTopic, SecureEnrollmentStore, SecureStoreError};
use tinkle_sdk_schema::methods::{messagesservice::GET_DIALOGS, usersservice as users};

const PEER: i64 = 77;
const ABOUT: i32 = PrivacyTopic::About as i32;

// Like account_tests::protected_store, but each installation has its own
// immutable ACTIVE record and the corresponding encrypted Returning identity.
struct Active(crate::SecretBlob);

#[async_trait::async_trait]
impl SecureEnrollmentStore for Active {
    async fn namespace_snapshot(
        &self,
    ) -> Result<Option<crate::EnrollmentNamespaceSnapshot>, SecureStoreError> {
        Ok(Some(crate::EnrollmentNamespaceSnapshot {
            incarnation: "privacy".into(),
            revision: "1".into(),
            cleanup_pending: false,
            has_pending: false,
            active: self.load_active().await?,
        }))
    }

    async fn load_active(&self) -> Result<Option<crate::SecretBlob>, SecureStoreError> {
        Ok(Some(crate::SecretBlob::new(
            self.0.expose_secret().to_vec(),
        )))
    }

    async fn load_operation(&self, _: &str) -> Result<Option<crate::SecretBlob>, SecureStoreError> {
        Err(SecureStoreError)
    }

    async fn commit(
        &self,
        _: crate::SecureWrite,
        _: &str,
        _: &crate::SecretBlob,
    ) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }

    async fn clear(&self) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }
}

#[derive(Clone, Copy)]
struct Snapshot {
    audience: PrivacyAudience,
    about: Option<&'static str>,
}

const ORIGINAL: Snapshot = Snapshot {
    audience: PrivacyAudience::Contacts,
    about: Some("shared description"),
};
const OWNER_ONLY: Snapshot = Snapshot {
    audience: PrivacyAudience::Nobody,
    ..ORIGINAL
};
const FINAL: Snapshot = Snapshot {
    about: None,
    ..OWNER_ONLY
};

#[derive(Clone, Copy)]
pub(super) struct Source {
    pub(super) handle: u8,
    pub(super) cut: &'static [u8],
    view: Snapshot,
    pub(super) gate: Option<&'static str>,
    pub(super) peer_requested: bool,
}

impl Source {
    fn session(self) -> String {
        format!("12345678-1234-4234-8234-{:012}", self.handle)
    }

    pub(super) fn store(
        self,
        expiry: i64,
    ) -> (Arc<dyn SecureEnrollmentStore>, p::DeviceEnrollmentStatus) {
        let trust = support::trust();
        let status = p::DeviceEnrollmentStatus {
            operation_id: self.session(),
            session_id: self.session(),
            handle: vec![self.handle; 8].into(),
            enrollment_epoch: 1,
            account_auth_epoch: 1,
            user_id: 42,
            scope: p::DeviceKeyScope::Account as i32,
            state: p::DeviceEnrollmentState::Active as i32,
            expires_at: Some(prost_types::Timestamp {
                seconds: expiry,
                nanos: 0,
            }),
        };
        let mut bytes = b"TINKLE-ENROLL-1".to_vec();
        bytes.extend(status.operation_id.as_bytes());
        bytes.extend([0x11; 32]);
        bytes.extend(trust.server_public_key);
        bytes.extend(trust.server_key_id.to_be_bytes());
        bytes.extend((trust.scope.len() as u16).to_be_bytes());
        bytes.extend(trust.scope.as_bytes());
        let metadata = status.encode_to_vec();
        bytes.extend((metadata.len() as u32).to_be_bytes());
        bytes.extend(metadata);
        bytes.extend([9; 32]);
        let blob = crate::SecretBlob::new(bytes);
        assert_eq!(
            crate::enrollment::retained_metadata(&blob).unwrap().1,
            status
        );
        (Arc::new(Active(blob)), status)
    }

    pub(super) fn answer(self, r: &RpcRequest) -> Option<Vec<u8>> {
        let bytes = r.payload.as_slice();
        Some(match r.method.as_str() {
            a::GET_SESSIONS => current_session(&self.session()),
            a::GET_PRIVACY if p::GetPrivacyRequest::decode(bytes).unwrap().kind == ABOUT => {
                privacy(self.view.audience)
            }
            c::GET_CONTACTS => p::GetContactsResponse {
                saved_count: 1,
                contacts: vec![p::Contact {
                    user_id: PEER,
                    first_name: "Contact".into(),
                    phone: "+12025550123".into(),
                    custom_id: "001".into(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            users::GET_USERS => {
                let req = p::GetUsersRequest::decode(bytes).unwrap();
                assert_eq!(req.users.len(), 1);
                assert_eq!(req.users[0].user_id, PEER);
                p::GetUsersResponse {
                    users: vec![p::User {
                        user_type: Some(p::user::UserType::Data(p::user::UserData {
                            id: PEER,
                            name: Some("Peer".into()),
                            about: self.view.about.map(str::to_owned),
                            ..Default::default()
                        })),
                    }],
                }
                .encode_to_vec()
            }
            users::GET_USER_COMPLETE
                if p::GetUserCompleteRequest::decode(bytes).unwrap().user_id == PEER =>
            {
                p::GetUserCompleteResponse {
                    id: PEER,
                    name: Some("Peer".into()),
                    about: self.view.about.map(str::to_owned),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }

    async fn open(self, path: &str, page: Option<ResultPage>) -> Fixture {
        Fixture::with_plan(
            path,
            4_102_444_800,
            None,
            Plan {
                ordinary: self.cut.is_empty(),
                privacy: Some(self),
                release_lists: true,
                page,
                ..Default::default()
            },
        )
        .await
    }
}

fn privacy(audience: PrivacyAudience) -> Vec<u8> {
    p::GetPrivacyResponse {
        setting: Some(p::PrivacySetting {
            kind: ABOUT,
            allow_value: audience as i32,
            rules: vec![],
        }),
    }
    .encode_to_vec()
}

fn rule() -> Change {
    Change::PrivacyChanged(p::PrivacyChanged { kind: ABOUT })
}

fn page(next: &[u8], changes: Vec<Change>) -> ResultPage {
    ResultPage::Complete(p::UpdateBatch {
        updates: changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect(),
        next_state: Some(state(next)),
    })
}

fn work(f: &Fixture) -> Vec<(i64, i64, i64)> {
    f.sql
        .prepare(
            "SELECT kind,selector,revision FROM recipient_account_work_v1
        WHERE principal='user:42' ORDER BY kind,selector",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

// Public delivery uses a nonblocking final SQLite check. Retry only a refused
// read, never a mismatched value, within this same installation and boundary.
async fn local<T>(f: &Fixture, read: impl AsyncFn() -> Result<T, TinkleError>) -> T {
    let generation = f.client.session_generation().unwrap();
    let ordinary = f.plan.lock().unwrap().ordinary;
    let position = (!ordinary).then(|| (f.progress(), work(f)));
    timeout(WAIT, async {
        loop {
            match read().await {
                Err(TinkleError::Sync(reason))
                    if reason == "directory scope changed"
                        || reason == "account preference scope changed" =>
                {
                    assert!(f.client.session_state.active_on(&generation));
                    if let Some(expected) = &position {
                        assert_eq!(&(f.progress(), work(f)), expected);
                    }
                    tokio::task::yield_now().await;
                }
                result => return result.unwrap(),
            }
        }
    })
    .await
    .unwrap()
}

async fn check(f: &Fixture, expected: Snapshot, checkpoint: &[u8]) {
    if !checkpoint.is_empty() {
        f.wait(checkpoint, 0, Status::CaughtUp).await;
    }
    // Ordinary foreground completion does not cover the account workers.
    let generation = f.client.session_generation().unwrap();
    let demand = &generation.account_updates;
    let (epoch, _) = f
        .client
        .session_state
        .preference_epoch(&generation)
        .unwrap();
    let current = format!("{epoch:032x}");
    timeout(WAIT, async {
        loop {
            assert!(f.client.session_state.active_on(&generation));
            if f.client.cloud_sync_status().await == Status::CaughtUp
                && demand.current(demand.revision())
                && (!checkpoint.is_empty()
                    || f.plan.lock().unwrap().privacy.unwrap().peer_requested)
                && f.sql
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM directory_v1
                    WHERE principal='user:42' AND user_id=77 AND extended IS NOT NULL)
                    AND (SELECT count(payload) FROM account_preferences_v1
                        WHERE principal='user:42' AND slot<12 AND generation=?1)=11",
                        [&current],
                        |r| r.get::<_, bool>(0),
                    )
                    .unwrap()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for (topic, audience) in [
        (PrivacyTopic::About, expected.audience),
        (PrivacyTopic::Calls, PrivacyAudience::Contacts),
    ] {
        let row = local(f, async || {
            f.client.account().local_privacy_preference(42, topic).await
        })
        .await
        .unwrap();
        assert!(row.fresh && row.value.exceptions.is_empty());
        assert_eq!((row.value.topic, row.value.audience), (topic, audience));
    }
    let mut rows = local(f, async || f.client.local_users(42, vec![PEER]).await).await;
    assert_eq!(rows.len(), 1);
    rows.push(local(f, async || f.client.local_user_profile(42, PEER).await).await);
    for row in rows {
        let LocalUser::Visible { profile } = row else {
            panic!("peer still missing");
        };
        assert_eq!(profile.user_id, PEER);
        assert!(
            profile.name.as_deref() == Some("Peer") && profile.about.as_deref() == expected.about
        );
    }
    let contacts = local(f, async || {
        f.client.local_contacts(42, String::new(), 0, 10).await
    })
    .await
    .unwrap();
    assert_eq!(contacts.contacts.len(), 1);
    assert_eq!(contacts.contacts[0].user_id, PEER);
    assert!(work(f).is_empty());
    let plan = f.plan.lock().unwrap();
    if checkpoint.is_empty() {
        assert!(plan.cuts == 0 && plan.polls.is_empty());
        for method in [
            GET_DIALOGS,
            a::GET_PRIVACY,
            users::GET_USERS,
            users::GET_USER_COMPLETE,
        ] {
            assert!(plan.reads.iter().any(|m| m == method));
        }
    } else {
        assert_eq!(f.progress(), (checkpoint.to_vec(), 0, false));
    }
}

async fn scan(path: &str, view: Snapshot) {
    let f = Source {
        handle: 7,
        cut: b"",
        view,
        gate: None,
        peer_requested: false,
    }
    .open(path, None)
    .await;
    check(&f, view, b"").await;
    finish(f).await;
}

async fn finish(f: Fixture) {
    // Plan::answer is an allowlist of reads. An unexpected RPC (including any
    // mutation) panics under this lock, even if it races the last assertion.
    let plan = f.plan.clone();
    f.stop().await;
    assert!(!plan.is_poisoned());
}

async fn pending(f: &mut Fixture, checkpoint: &[u8], method: &str) -> (RpcRequest, Reply) {
    let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, method);
    // Validate the exact selector even when the reply will be discarded.
    assert!(f
        .plan
        .lock()
        .unwrap()
        .privacy
        .unwrap()
        .answer(&req)
        .is_some());
    timeout(WAIT, async {
        loop {
            let status = f.client.cloud_sync_status().await;
            assert_ne!(status, Status::CaughtUp);
            if status == Status::Failed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        f.progress(),
        (checkpoint.to_vec(), Pending::Refresh as i64, false)
    );
    assert!(!reply.0.is_closed());
    (req, reply)
}

#[tokio::test]
async fn independent_privacy_and_peer_withdrawal_match_full_scans_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let (a_path, b_path, full) = (open("a"), open("b"), open("scan"));
    let first = Source {
        handle: 8,
        cut: b"a0",
        view: ORIGINAL,
        gate: None,
        peer_requested: false,
    };
    let second = Source {
        handle: 9,
        cut: b"b0",
        ..first
    };
    scan(&full, ORIGINAL).await;
    let mut a = first.open(&a_path, None).await;
    check(&a, ORIGINAL, first.cut).await;
    let b = second.open(&b_path, None).await;
    check(&b, ORIGINAL, second.cut).await;
    finish(b).await;

    // A second owner hint supersedes an in-flight read. Neither the old
    // answer nor the owner rule itself establishes anything about peer 77.
    a.plan.lock().unwrap().privacy = Some(Source {
        gate: Some(a::GET_PRIVACY),
        view: Snapshot {
            audience: PrivacyAudience::Everyone,
            ..ORIGINAL
        },
        ..first
    });
    a.send(page(b"a1", vec![rule()]), false, false).await;
    let (_, old) = pending(&mut a, b"a1", a::GET_PRIVACY).await;
    let before = work(&a);
    assert!(matches!(before.as_slice(), [(4, 4, _)]));
    a.plan.lock().unwrap().privacy.as_mut().unwrap().view = OWNER_ONLY;
    a.client
        .session_generation()
        .unwrap()
        .profile_hint(&[p::Update {
            change: Some(rule()),
        }]);
    let (_, current) = pending(&mut a, b"a1", a::GET_PRIVACY).await;
    let _ = old.send(privacy(PrivacyAudience::Everyone));
    assert_eq!(work(&a), before);
    assert!(local(&a, async || a
        .client
        .account()
        .local_privacy_preference(42, PrivacyTopic::About)
        .await)
    .await
    .is_none());
    assert_ne!(a.client.cloud_sync_status().await, Status::CaughtUp);
    a.plan.lock().unwrap().privacy.as_mut().unwrap().gate = None;
    current.send(privacy(OWNER_ONLY.audience)).unwrap();
    check(&a, OWNER_ONLY, b"a1").await;
    scan(&full, OWNER_ONLY).await;

    // The second rule change is also delivered durably. Only UserChanged
    // invalidates the peer. Its first full read still has the old disclosure.
    let peer = Change::UserChanged(p::UserChanged { user_id: PEER });
    let reading = Source {
        view: OWNER_ONLY,
        gate: Some(users::GET_USER_COMPLETE),
        ..first
    };
    a.plan.lock().unwrap().privacy = Some(reading);
    a.send(page(b"a2", vec![rule(), peer.clone()]), false, false)
        .await;
    let (old_request, late) = pending(&mut a, b"a2", users::GET_USER_COMPLETE).await;
    let durable = work(&a);
    assert!(matches!(durable.as_slice(), [(2, PEER, _), (4, 4, _)]));
    let interrupted = Source {
        view: FINAL,
        ..reading
    };
    a.plan.lock().unwrap().privacy = Some(interrupted);
    a.client
        .session_generation()
        .unwrap()
        .profile_hint(&[p::Update {
            change: Some(peer.clone()),
        }]);
    // Wait for committed withdrawal while the *live* peer still owns its
    // reply. Dropping a reply after closing the socket cannot prove fencing.
    timeout(WAIT, async {
        loop {
            assert_ne!(a.client.cloud_sync_status().await, Status::CaughtUp);
            if a.sql
                .query_row(
                    "SELECT basic IS NULL AND extended IS NULL FROM directory_v1
                 WHERE principal='user:42' AND user_id=77",
                    [],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    late.send(reading.answer(&old_request).unwrap()).unwrap();
    let (_, interrupted_read) = pending(&mut a, b"a2", users::GET_USER_COMPLETE).await;
    assert_eq!(work(&a), durable);
    assert!(matches!(
        local(&a, async || a.client.local_user_profile(42, PEER).await).await,
        LocalUser::Unknown { user_id: PEER }
    ));
    finish(a).await;
    drop(interrupted_read);

    // B missed both transitions and consumes both from its own old cut.
    let b = Source {
        view: FINAL,
        ..second
    }
    .open(
        &b_path,
        Some(page(b"b1", vec![rule(), rule(), peer.clone(), peer])),
    )
    .await;
    check(&b, FINAL, b"b1").await;
    {
        let plan = b.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.polls.first().is_some_and(|p| p == second.cut));
    }
    finish(b).await;
    let mut a = interrupted.open(&a_path, None).await;
    let (request, fresh) = pending(&mut a, b"a2", users::GET_USER_COMPLETE).await;
    assert_eq!(work(&a), durable);
    assert!(matches!(
        local(&a, async || a.client.local_user_profile(42, PEER).await).await,
        LocalUser::Unknown { user_id: PEER }
    ));
    assert_ne!(a.client.cloud_sync_status().await, Status::CaughtUp);
    a.plan.lock().unwrap().privacy.as_mut().unwrap().gate = None;
    fresh.send(interrupted.answer(&request).unwrap()).unwrap();
    check(&a, FINAL, b"a2").await;
    {
        let plan = a.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.polls.iter().all(|p| p == b"a2"));
    }
    // The live withdrawal did not stand in for durable delivery of the
    // second peer event. Replaying it must not revive the old disclosure.
    a.send(
        page(
            b"a3",
            vec![Change::UserChanged(p::UserChanged { user_id: PEER })],
        ),
        false,
        false,
    )
    .await;
    check(&a, FINAL, b"a3").await;
    finish(a).await;
    scan(&full, FINAL).await;
}
