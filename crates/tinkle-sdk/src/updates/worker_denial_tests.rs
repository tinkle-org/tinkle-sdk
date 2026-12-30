//! A payload-only override cannot exercise the Returning denial reducer.
use super::*;
use crate::{PrivacyAudience, PrivacyTopic, SensitiveContentPreference, TinkleError};
use rpc::{accountservice as a, contactsservice as c, usersservice as u};
use rusqlite::Connection;
use std::sync::atomic::AtomicBool;
use syntra_core::proto::{RpcError, RpcRequest};

#[path = "worker_owner_tests.rs"]
mod owner;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Selector {
    Peer,
    Owner,
    Contacts,
    Block,
    Privacy,
    Notifications,
    Content,
    Gallery,
    Sessions,
}

impl Selector {
    fn change(self) -> Change {
        let index = match self {
            Self::Peer => 0,
            Self::Owner => return Change::UserChanged(p::UserChanged { user_id: OWNER }),
            Self::Contacts => 1,
            Self::Block => 2,
            Self::Privacy => 3,
            Self::Notifications => 4,
            Self::Content => 5,
            Self::Gallery => 6,
            Self::Sessions => 7,
        };
        hints().remove(index)
    }

    fn work(self) -> &'static [(i64, i64)] {
        match self {
            Self::Peer => &[(2, PEER)],
            Self::Owner => &[(5, 0)],
            Self::Contacts => &[(1, 1), (1, 2), (3, 0)],
            Self::Block => &[(1, 3), (2, PEER)],
            Self::Privacy => &[(4, 4)],
            Self::Notifications => &[(4, 8)],
            Self::Content => &[(4, 10)],
            Self::Gallery => &[(4, 11)],
            Self::Sessions => &[(4, 12)],
        }
    }

    // Match the actual request, not just any startup/repair in the same domain.
    fn matches(self, req: &RpcRequest) -> bool {
        let bytes = req.payload.as_slice();
        match (self, req.method.as_str()) {
            (Self::Peer, u::GET_USERS) => {
                let users = p::GetUsersRequest::decode(bytes).unwrap().users;
                users.len() == 1 && users[0].user_id == PEER
            }
            (Self::Owner, u::GET_USER_COMPLETE) => {
                p::GetUserCompleteRequest::decode(bytes).unwrap().user_id == OWNER
            }
            (Self::Contacts, c::GET_CONTACTS) => {
                p::GetContactsRequest::decode(bytes).unwrap().hash == 0
            }
            (Self::Block, c::GET_BLOCKED) => {
                let r = p::GetBlockedRequest::decode(bytes).unwrap();
                r.offset == 0 && r.limit == 100
            }
            (Self::Privacy, a::GET_PRIVACY) => {
                p::GetPrivacyRequest::decode(bytes).unwrap().kind == 4
            }
            (Self::Notifications, a::GET_NOTIFICATION_SETTINGS)
            | (Self::Content, a::GET_CONTENT_SETTINGS)
            | (Self::Gallery, a::GET_PROFILE_PHOTOS)
            | (Self::Sessions, a::GET_SESSIONS) => bytes.is_empty(),
            _ => false,
        }
    }

    fn withdrawn(self, db: &Connection) {
        let query = match self {
            Self::Peer => {
                "SELECT basic IS NULL AND extended IS NULL FROM directory_v1
                WHERE principal='user:42' AND user_id=77"
            }
            Self::Owner => {
                "SELECT phone IS NULL AND display_name IS NULL FROM self_profile_v1
                WHERE principal='user:42'"
            }
            Self::Contacts => {
                "SELECT contacts IS NULL FROM directory_v1
                WHERE principal='user:42' AND user_id=0"
            }
            Self::Block => {
                "SELECT blocked IS NULL FROM directory_v1
                WHERE principal='user:42' AND user_id=0"
            }
            _ => {
                "SELECT payload IS NULL AND generation IS NULL FROM account_preferences_v1
                WHERE principal='user:42' AND slot=(SELECT selector FROM recipient_account_work_v1
                WHERE kind=4 AND principal='user:42')"
            }
        };
        assert!(
            db.query_row(query, [], |r| r.get::<_, bool>(0)).unwrap(),
            "{self:?}"
        );
    }

    fn refusal(self) -> &'static str {
        match self {
            Self::Peer | Self::Contacts | Self::Block => "directory scope changed",
            _ => "account preference scope changed",
        }
    }

    // Distinguish a withdrawn value (None), a refused read (Err), and the
    // authoritative reply, including a negative block answer and empty gallery.
    async fn projection(self, client: &Client) -> Result<Option<bool>, TinkleError> {
        let account = client.account();
        Ok(match self {
            Self::Peer => match client.local_user_profile(OWNER, PEER).await? {
                LocalUser::Unknown { user_id: PEER } => None,
                LocalUser::Visible { profile } => Some(profile.name.as_deref() == Some("Ari")),
                _ => Some(false),
            },
            Self::Owner => account
                .local_self_profile()
                .await?
                .map(|p| p.user_id == OWNER && p.display_name == "Owner"),
            Self::Contacts => client
                .local_contacts(OWNER, String::new(), 0, 10)
                .await?
                .map(|list| list.contacts.len() == 1 && list.contacts[0].user_id == PEER),
            Self::Block => client.local_is_blocked(OWNER, PEER).await?.map(|b| !b),
            Self::Privacy => account
                .local_privacy_preference(OWNER, PrivacyTopic::About)
                .await?
                .map(|row| row.fresh && row.value.audience == PrivacyAudience::Contacts),
            Self::Notifications => account
                .local_notification_preference(OWNER, NotificationCategory::Groups)
                .await?
                .map(|row| row.fresh && row.value.preview == Some(true)),
            Self::Content => account
                .local_sensitive_content(OWNER)
                .await?
                .map(|row| row.fresh && row.value == SensitiveContentPreference::Disabled),
            Self::Gallery => account
                .local_owner_photo_gallery(OWNER)
                .await?
                .map(|row| row.fresh && row.value.revision == 1 && row.value.ids.is_empty()),
            Self::Sessions => account
                .local_session_summaries(OWNER)
                .await?
                .map(|row| row.fresh && row.value.len() == 1 && row.value[0].current),
        })
    }

    async fn repaired(self, client: &Client, db: &Connection, checkpoint: &[u8]) {
        caught_up(client, db, checkpoint).await;
        let value = local_read(client, db, self.refusal(), async || {
            self.projection(client).await
        })
        .await;
        assert_eq!(value, Some(true));
    }
}

struct Read {
    reply: oneshot::Sender<Outcome>,
    payload: Vec<u8>,
}

impl Read {
    fn succeed(self) {
        assert!(self.reply.send(Outcome::Payload(self.payload)).is_ok());
    }
}

struct Fixture {
    client: Client,
    host: HostHandle,
    gate: Gateway,
    hold: Arc<AtomicBool>,
    reads: mpsc::Receiver<Read>,
}

fn disposition(req: &RpcRequest) -> Outcome {
    assert_eq!(req.method, rpc::authservice::GET_ENROLLMENT_DISPOSITION);
    let request = p::GetEnrollmentDispositionRequest::decode(&*req.payload).unwrap();
    Outcome::Payload(
        p::GetEnrollmentDispositionResponse {
            reference: request.reference,
            disposition: p::DeviceEnrollmentDisposition::Unknown as i32,
        }
        .encode_to_vec(),
    )
}

async fn answer(peer: &Peer, intercept: &Intercept, req: &RpcRequest) -> Vec<u8> {
    let (reply, wait) = oneshot::channel();
    intercept.send((req.clone(), reply)).unwrap();
    match wait.await.unwrap() {
        Some(bytes) => bytes,
        // The shared peer configures only Users. Give the selected Groups
        // category a value so its withdrawal is observable in the public API.
        None if req.method == a::GET_NOTIFICATION_SETTINGS => p::GetNotificationSettingsResponse {
            settings: vec![p::NotificationSetting {
                scope: NotificationCategory::Groups as i32,
                preview: Some(true),
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        None => peer.reply(&req.method, &req.payload, false).await,
    }
}

impl Fixture {
    // Keep the protected restore, normal typed Peer replies and recipient page
    // plan. Only the selected worker can receive an error instead of a payload.
    async fn open(path: &str, store: Arc<Active>, selector: Selector, hold: bool) -> Self {
        let gate = Gateway::new();
        let hold = Arc::new(AtomicBool::new(hold));
        let (tx, reads) = mpsc::channel(4);
        let (trust, status) = crate::enrollment::retained_metadata(&store.0).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            TrustSource::Bootstrap(trust.clone()),
            Arc::new(Storage::open(path).unwrap()),
        );
        let peer = Arc::new(Peer::default());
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
            let hold = hold.clone();
            let tx = tx.clone();
            let intercept = gate.intercept.clone();
            let socket = listener.accept().await.unwrap().0;
            support::accept_with_security(socket, security, move |req, _| {
                let peer = peer.clone();
                let hold = hold.clone();
                let tx = tx.clone();
                let intercept = intercept.clone();
                async move {
                    let outcome = if mode == sc::Mode::Bootstrap {
                        disposition(&req)
                    } else {
                        let payload = answer(&peer, &intercept, &req).await;
                        if hold.load(Ordering::SeqCst) && selector.matches(&req) {
                            let (reply, wait) = oneshot::channel();
                            assert!(tx.send(Read { reply, payload }).await.is_ok());
                            wait.await.unwrap()
                        } else {
                            Outcome::Payload(payload)
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            })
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
        Self {
            client,
            host,
            gate,
            hold,
            reads,
        }
    }

    async fn read(&mut self) -> Read {
        let read = timeout(DEADLINE, self.reads.recv()).await.unwrap().unwrap();
        assert!(!read.reply.is_closed());
        read
    }

    async fn page(&mut self, selector: Selector, checkpoint: &[u8]) {
        self.hold.store(true, Ordering::SeqCst);
        let page = complete(vec![selector.change()], checkpoint);
        self.gate.plan.lock().unwrap().pages.push_back(page);
        self.client.request_sync(OWNER).await.unwrap();
    }

    async fn pending(&mut self, db: &Connection, selector: Selector, checkpoint: &[u8]) -> Read {
        let generation = self.client.session_generation().unwrap();
        let manager = self.client.live_mgr().await.unwrap();
        let mut status = manager.cloud_status.subscribe();
        let read = tokio::select! {
            read = self.read() => read,
            _ = status.wait_for(|s| !s.requested && s.status == CloudSyncStatus::CaughtUp) => {
                let (token, pending, count) = progress(db);
                panic!(
                    "caught up without the {selector:?} worker: page applied={}, pending={pending}, obligations={count}",
                    token == checkpoint
                )
            }
        };
        until(async || {
            let status = self.client.cloud_sync_status().await;
            assert_ne!(status, CloudSyncStatus::CaughtUp);
            status == CloudSyncStatus::Failed
        })
        .await;
        let expected = (checkpoint.to_vec(), 2, selector.work().len() as i64);
        assert_eq!(progress(db), expected);
        let work = obligations(db);
        assert_eq!(
            work.iter().map(|&(k, s, _)| (k, s)).collect::<Vec<_>>(),
            selector.work()
        );
        // Other startup workers can still own the SQLite delivery lock. Only
        // retry contention while this exact withdrawal remains outstanding.
        timeout(WAIT, async {
            loop {
                assert!(self.client.session_state.active_on(&generation));
                assert_eq!(
                    self.client.cloud_sync_status().await,
                    CloudSyncStatus::Failed
                );
                assert_eq!(progress(db), expected);
                assert_eq!(obligations(db), work);
                selector.withdrawn(db);
                match selector.projection(&self.client).await {
                    Err(TinkleError::Sync(reason)) if reason == selector.refusal() => {
                        tokio::task::yield_now().await;
                    }
                    result => {
                        assert_eq!(result.unwrap(), None);
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
        assert!(!read.reply.is_closed());
        read
    }

    async fn close(self) {
        let generation = self.client.session_state.generation().unwrap();
        timeout(DEADLINE, self.client.stop()).await.unwrap();
        assert!(generation.closed.is_cancelled() && generation.retiring.load(Ordering::SeqCst));
        assert!(!self.client.session_state.active_on(&generation));
        assert_eq!(
            self.client.cloud_sync_status().await,
            CloudSyncStatus::Unknown
        );
        self.host.close().await;
    }

    async fn reopen(
        path: &str,
        store: Arc<Active>,
        selector: Selector,
        checkpoint: &[u8],
        work: &[(i64, i64, i64)],
    ) -> (Self, Connection) {
        let db = Connection::open(path).unwrap();
        assert_eq!(progress(&db), (checkpoint.to_vec(), 2, work.len() as i64));
        assert_eq!(obligations(&db), work);
        selector.withdrawn(&db);
        let mut f = Self::open(path, store, selector, true).await;
        let fresh = f.client.session_generation().unwrap();
        assert!(f.client.session_state.active_on(&fresh));
        assert!(!f.client.committed_sync_enabled());
        if selector == Selector::Sessions {
            // InitConnect's review predates the resumed demand. Let it finish only
            // once superseded, so it cannot fill slot 12 for the reissued review.
            let first = f.read().await;
            let startup = f.client.session_state.preference_epoch(&fresh).unwrap();
            f.client.start_committed_sync().await.unwrap();
            until(async || f.client.session_state.preference_epoch(&fresh).unwrap() != startup)
                .await;
            first.succeed();
        } else {
            f.client.start_committed_sync().await.unwrap();
        }
        let repair = f.pending(&db, selector, checkpoint).await;
        assert_eq!(obligations(&db), work);
        assert_eq!(f.gate.plan.lock().unwrap().cuts, 0);
        f.hold.store(false, Ordering::SeqCst);
        repair.succeed();
        selector.repaired(&f.client, &db, checkpoint).await;
        assert!(obligations(&db).is_empty());
        assert_eq!(f.gate.plan.lock().unwrap().cuts, 0);
        (f, db)
    }
}

async fn exercise(selector: Selector) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let mut f = Fixture::open(path, store.clone(), selector, false).await;
    let db = Connection::open(path).unwrap();
    populate(&f.client, &db).await;
    f.client.start_committed_sync().await.unwrap();
    selector.repaired(&f.client, &db, b"cut").await;
    let old = f.client.session_generation().unwrap();
    let session = f.client.subscribe_session_state().await.unwrap();
    let before = crate::session_review_tests::review(&session).await;
    assert_eq!(before.status.authorization, SessionAuthorization::Active);
    f.page(selector, b"denied").await;
    let read = f.pending(&db, selector, b"denied").await;
    let work = obligations(&db);
    let durable = progress(&db);
    let status = f.client.subscribe_sync_status(OWNER).await.unwrap();
    assert_eq!(status.next().await.unwrap(), Some(CloudSyncStatus::Failed));
    let observation = f.client.retirement.hold_observation().await;
    read.reply
        .send(Outcome::Error(RpcError {
            code: syntra_core::ErrorCode::PermissionDenied as i32,
            message: "denied".into(),
        }))
        .unwrap();
    until(async || f.client.session_state.denied()).await;
    assert!(f.client.retirement.has_pending_loss());
    let denied = timeout(WAIT, session.next()).await.unwrap().unwrap();
    assert!(denied.revision > before.revision && denied.sessions.is_none());
    assert_eq!(denied.status.authorization, SessionAuthorization::Unknown);
    assert_eq!(denied.reason, None);
    assert_eq!(
        f.client.session_status().await.authorization,
        SessionAuthorization::Unknown
    );
    assert!(!f.client.session_state.active_on(&old));
    assert_eq!(status.next().await.unwrap(), None);
    assert!(f.client.subscribe_sync_status(OWNER).await.is_err());
    assert!(f.client.request_sync(OWNER).await.is_err());
    assert_eq!(f.client.cloud_sync_status().await, CloudSyncStatus::Unknown);
    assert!(selector.projection(&f.client).await.is_err());
    assert_eq!(progress(&db), durable);
    assert_eq!(obligations(&db), work);
    selector.withdrawn(&db);
    drop((status, session, observation));
    timeout(WAIT, old.closed.cancelled()).await.unwrap();
    f.close().await;
    drop(db);

    let (mut f, db) = Fixture::reopen(path, store.clone(), selector, b"denied", &work).await;
    let fresh = f.client.session_generation().unwrap();
    assert!(!Arc::ptr_eq(&old, &fresh));
    assert!(!f.client.session_state.active_on(&old));
    // Capture the positive review before the page withdraws it. No positive
    // replacement is allowed while the new GetSessions is held.
    let session = f.client.subscribe_session_state().await.unwrap();
    let before = crate::session_review_tests::review(&session).await;
    f.page(selector, b"late").await;
    let late = f.pending(&db, selector, b"late").await;
    // SessionChanged and the rescan can each dirty the coordinator. Ensure
    // the reply under test isn't already obsolete before the scope change.
    let mut late = if selector == Selector::Sessions {
        let withdrawn = timeout(WAIT, session.next()).await.unwrap().unwrap();
        assert!(withdrawn.revision > before.revision && withdrawn.sessions.is_none());
        assert_eq!(withdrawn.status.authorization, SessionAuthorization::Active);
        f.client.session_state.dirty(Some(fresh.clone()));
        late.succeed();
        let current = f.read().await;
        selector.withdrawn(&db);
        assert_eq!(f.client.cloud_sync_status().await, CloudSyncStatus::Failed);
        current
    } else {
        late
    };
    {
        let plan = f.gate.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert_eq!(plan.polls.first().unwrap(), b"denied");
    }
    let work = obligations(&db);
    let durable = progress(&db);
    let status = f.client.subscribe_sync_status(OWNER).await.unwrap();
    assert_eq!(status.next().await.unwrap(), Some(CloudSyncStatus::Failed));
    // A distinct, valid date identifies this particular late reply in the
    // public review stream independently of the SQLite summary slot.
    const LATE_DATE: i64 = 1_700_000_042;
    let (_, review) = f.client.session_state.preference_epoch(&fresh).unwrap();
    if selector == Selector::Sessions {
        assert!(f.client.session_state.review_current(&fresh, review));
        let mut response = p::GetSessionsResponse::decode(&*late.payload).unwrap();
        assert_ne!(before.sessions.unwrap()[0].active_date, LATE_DATE);
        response.sessions[0].active_date = LATE_DATE;
        late.payload = response.encode_to_vec();
    }
    // Withdraw the source without closing the transport. Require delivery of
    // a valid success, not a dropped handler or a timeout standing in for it.
    f.client.invalidate_retirement_binding().await;
    assert_ne!(fresh.source_revision, f.client.retirement.revision());
    assert!(!f.client.session_state.review_current(&fresh, review));
    assert_eq!(status.next().await.unwrap(), None);
    assert!(f.client.is_connected().await && f.client.pending_len().await > 0);
    late.succeed();
    timeout(Duration::from_secs(1), async {
        while f.client.pending_len().await != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("late RPC did not drain on the original socket");
    assert!(f.client.is_connected().await);
    assert_eq!(f.client.cloud_sync_status().await, CloudSyncStatus::Unknown);
    assert!(f.client.request_sync(OWNER).await.is_err());
    assert!(selector.projection(&f.client).await.is_err());
    let published_late = selector == Selector::Sessions
        && timeout(Duration::from_millis(500), async {
            while let Some(state) = session.next().await {
                if state
                    .sessions
                    .is_some_and(|rows| rows.iter().any(|row| row.active_date == LATE_DATE))
                {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
    drop((status, session));
    f.close().await;
    assert_eq!(progress(&db), durable);
    assert_eq!(obligations(&db), work);
    selector.withdrawn(&db);
    drop((db, old, fresh));

    let (resumed, _db) = Fixture::reopen(path, store, selector, b"late", &work).await;
    resumed.close().await;
    assert!(!published_late, "late review published after source loss");
}

macro_rules! case {
    ($test:ident, $selector:ident) => {
        #[tokio::test(flavor = "current_thread")]
        async fn $test() {
            timeout(Duration::from_secs(60), exercise(Selector::$selector))
                .await
                .unwrap();
        }
    };
}

case!(recipient_denied_restart_scope_loss_late_28_peer, Peer);
case!(recipient_denied_restart_scope_loss_late_28_owner, Owner);
case!(
    recipient_denied_restart_scope_loss_late_29_contacts,
    Contacts
);
case!(recipient_denied_restart_scope_loss_late_30_block, Block);
case!(recipient_denied_restart_scope_loss_late_31_privacy, Privacy);
case!(
    recipient_denied_restart_scope_loss_late_32_notifications,
    Notifications
);
case!(recipient_denied_restart_scope_loss_late_33_content, Content);
case!(recipient_denied_restart_scope_loss_late_34_gallery, Gallery);
case!(
    recipient_denied_restart_scope_loss_late_35_sessions,
    Sessions
);
