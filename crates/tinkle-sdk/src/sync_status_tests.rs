use super::*;
use crate::session_review_tests::support;
use prost::Message;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcResult},
    secure_channel::{self, Secret32},
};
use tinkle_sdk_schema::methods::{accountservice, authservice, connectionservice, helpservice};
use tokio::{net::TcpListener, sync::oneshot};

use crate::push_enrollment as enrollment;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

type Reads = mpsc::Sender<oneshot::Sender<()>>;

async fn disposition(listener: &TcpListener) -> syntra_net::tcp::HostHandle {
    support::accept(listener.accept().await.unwrap().0, |r, _| async move {
        assert_eq!(r.method, authservice::GET_ENROLLMENT_DISPOSITION);
        let request = p::GetEnrollmentDispositionRequest::decode(&*r.payload).unwrap();
        let reply = p::GetEnrollmentDispositionResponse {
            reference: request.reference,
            disposition: p::DeviceEnrollmentDisposition::Unknown as i32,
        };
        Frame {
            version: 1,
            request_id: 1,
            body: Some(frame::Body::Result(RpcResult {
                outcome: Some(Outcome::Payload(reply.encode_to_vec())),
            })),
        }
    })
    .await
    .unwrap()
}

async fn accept(listener: &TcpListener, reads: Reads) -> syntra_net::tcp::HostHandle {
    accept_with_catalog(listener, reads, None).await
}

async fn accept_with_catalog(
    listener: &TcpListener,
    reads: Reads,
    catalog: Option<Reads>,
) -> syntra_net::tcp::HostHandle {
    let mut security = support::server_security();
    security.mode = secure_channel::Mode::Returning;
    security.store = Some(Arc::new(Keys));
    support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
        let reads = reads.clone();
        let catalog = catalog.clone();
        async move {
            use tinkle_sdk_schema::methods::{contactsservice, stickersservice, usersservice};
            let outcome = match r.method.as_str() {
                tinkle_sdk_schema::methods::socialservice::LIST_DAILY_ARCHIVE
                | tinkle_sdk_schema::methods::socialservice::LIST_POST_FEED
                | tinkle_sdk_schema::methods::socialservice::LIST_POSTS => Outcome::Payload(vec![]),
                tinkle_sdk_schema::methods::socialservice::LIST_DAILY_FEED => {
                    let request = p::ListDailyFeedRequest::decode(&*r.payload).unwrap();
                    assert_eq!((request.page_size, request.page_token), (Some(100), None));
                    Outcome::Payload(vec![])
                }
                tinkle_sdk_schema::methods::callsservice::LIST_CALL_HISTORY => {
                    let request = p::ListCallHistoryRequest::decode(&*r.payload).unwrap();
                    assert_eq!((request.page_size, request.page_token), (Some(100), None));
                    Outcome::Payload(vec![])
                }
                tinkle_sdk_schema::methods::callsservice::LIST_ACTIVE_CALLS
                    if r.payload.is_empty() =>
                {
                    Outcome::Payload(vec![])
                }
                "/example.Access/Denied" => Outcome::Error(syntra_core::proto::RpcError {
                    code: syntra_core::ErrorCode::PermissionDenied as i32,
                    ..Default::default()
                }),
                GET_DIALOGS => {
                    let (answer, held) = oneshot::channel();
                    reads.try_send(answer).unwrap();
                    let _ = held.await;
                    Outcome::Payload(vec![])
                }
                stickersservice::GET_OWNED_PACKS => {
                    let empty = crate::client::cloud::empty_foreground_reply(&r.method, &r.payload)
                        .expect("owned pack discovery");
                    if let Some(gate) = catalog {
                        let (answer, held) = oneshot::channel();
                        gate.try_send(answer).unwrap();
                        let _ = held.await;
                    }
                    Outcome::Payload(empty)
                }
                accountservice::GET_SESSIONS
                | accountservice::GET_PRIVACY
                | accountservice::GET_PROFILE_PHOTOS
                | accountservice::GET_NOTIFICATION_SETTINGS
                | accountservice::GET_CONTENT_SETTINGS
                | contactsservice::GET_CONTACTS
                | contactsservice::GET_BLOCKED
                | contactsservice::GET_SAVED
                | stickersservice::GET_INSTALLED_PACKS
                | stickersservice::GET_RECENT_STICKERS
                | stickersservice::GET_FAVORITE_STICKERS
                | usersservice::GET_USER_COMPLETE
                | helpservice::GET_CONFIG
                | helpservice::GET_APP_CONFIG => Outcome::Payload(vec![]),
                connectionservice::KEEP_ALIVE => Outcome::Payload(
                    p::KeepAliveResponse {
                        sequence: p::KeepAliveRequest::decode(&*r.payload).unwrap().sequence,
                    }
                    .encode_to_vec(),
                ),
                method => Outcome::Payload(
                    crate::client::cloud::empty_foreground_reply(method, &r.payload)
                        .unwrap_or_else(|| panic!("unexpected RPC: {method}")),
                ),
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
}

async fn caught_up(c: &Client) {
    while c.cloud_sync_status().await != Status::CaughtUp {
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn sync_status_survives_delayed_loss_observation_but_not_denial() {
    timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let c = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(Storage::open_in_memory().unwrap()),
        );
        c.set_principal_user_id(42).await;
        let (store, active) = crate::enrollment::review_tests::fixture_store(&c, 4102444800).await;
        c.bind_enrollment_store(store.clone()).await.unwrap();
        c.retirement
            .bind(support::trust(), &active, store, false, true);
        c.arm_retirement_schedule().await;
        let (tx, mut reads) = mpsc::channel(4);
        let (started, host) =
            tokio::join!(c.start_foreground_sync(), accept(&listener, tx.clone()));
        started.unwrap();
        let id = c.sup_state.lock().await.handle.as_ref().unwrap().id();
        reads.recv().await.unwrap().send(()).unwrap();
        caught_up(&c).await;
        let status = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(status.next().await.unwrap(), Some(Status::CaughtUp));

        let delay = c.retirement.hold_observation().await;
        host.close().await;
        while !c.retirement.has_pending_loss() {
            sleep(Duration::from_millis(10)).await;
        }
        assert!(!c.session_state.denied());
        assert_eq!(status.next().await.unwrap(), Some(Status::Unknown));
        assert!(matches!(
            c.request_sync(42).await,
            Err(TinkleError::NotConnected(_))
        ));
        let mut pending = Box::pin(status.next());
        assert!(timeout(Duration::from_millis(1100), &mut pending)
            .await
            .is_err());
        drop(delay);
        let check = disposition(&listener).await;
        c.retirement.scheduled_attempt_finished().await;
        assert_eq!(
            c.retirement.observation(),
            crate::EnrollmentObservation::Unknown
        );
        let (catalog, mut packs) = mpsc::channel(1);
        let resumed = accept_with_catalog(&listener, tx, Some(catalog)).await;
        let page = reads.recv().await.unwrap();
        assert_eq!(pending.await.unwrap(), Some(Status::Scanning));
        assert_eq!(id, c.sup_state.lock().await.handle.as_ref().unwrap().id());
        page.send(()).unwrap();
        // Dialog completion alone cannot attest the resumed catalog. Keep
        // the page pending through delivery of the intermediate status.
        let owned = packs.recv().await.unwrap();
        assert_eq!(status.next().await.unwrap(), Some(Status::CatchingUp));
        assert_eq!(c.cloud_sync_status().await, Status::CatchingUp);
        owned.send(()).unwrap();
        assert_eq!(status.next().await.unwrap(), Some(Status::CaughtUp));
        assert!(reads.is_empty() && packs.is_empty());

        let delay = c.retirement.hold_observation().await;
        let error = c
            .call_raw("/example.Access/Denied", vec![], 1000)
            .await
            .unwrap_err();
        assert_eq!(error.code(), syntra_core::ErrorCode::PermissionDenied);
        assert!(c.retirement.has_pending_loss() && c.session_state.denied());
        assert_eq!(status.next().await.unwrap(), None);
        assert!(c.subscribe_sync_status(42).await.is_err());
        assert!(c.request_sync(42).await.is_err());
        drop(delay);
        c.stop().await;
        check.close().await;
        resumed.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_status_wakes_one_supervisor_across_same_owner_restore() {
    timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let c = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            support::source(),
            db.clone(),
        );
        let (tx, mut reads) = mpsc::channel(4);
        let trust = support::trust();
        assert!(matches!(
            c.request_sync(42).await,
            Err(TinkleError::SignedOut)
        ));
        assert!(c.subscribe_sync_status(42).await.is_err());
        let ((), host) = tokio::join!(
            enrollment::restore(&c, &trust, 42),
            accept(&listener, tx.clone())
        );
        assert!(matches!(
            c.request_sync(42).await,
            Err(TinkleError::Sync(_))
        ));
        let (a, b) = tokio::join!(c.start_foreground_sync(), c.start_foreground_sync());
        a.unwrap();
        b.unwrap();
        let id = c.sup_state.lock().await.handle.as_ref().unwrap().id();
        // The first read is already in flight without an observer.
        let initial = reads.recv().await.unwrap();
        assert!(matches!(
            c.request_sync(43).await,
            Err(TinkleError::SignedOut)
        ));
        let first = c.subscribe_sync_status(42).await.unwrap();
        let second = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(first.next().await.unwrap(), Some(Status::Scanning));
        assert_eq!(second.next().await.unwrap(), Some(Status::Scanning));
        let mut pending = Box::pin(first.next());
        assert!(timeout(Duration::from_millis(30), &mut pending)
            .await
            .is_err());
        assert!(matches!(
            first.next().await,
            Err(TinkleError::Subscription(_))
        ));
        first.stop();
        assert_eq!(pending.await.unwrap(), None);
        for _ in 0..16 {
            c.request_sync(42).await.unwrap();
        }
        assert!(reads.is_empty());
        initial.send(()).unwrap();
        let followup = reads.recv().await.unwrap();
        assert_eq!(c.cloud_sync_status().await, Status::Scanning);
        followup.send(()).unwrap();
        caught_up(&c).await;
        assert_eq!(second.next().await.unwrap(), Some(Status::CaughtUp));
        assert!(timeout(Duration::from_millis(1100), second.next())
            .await
            .is_err());
        assert!(reads.is_empty());
        c.request_sync(42).await.unwrap();
        assert_ne!(c.cloud_sync_status().await, Status::CaughtUp);
        let stale = reads.recv().await.unwrap();
        let ((), replacement) = tokio::join!(
            enrollment::restore(&c, &trust, 42),
            accept(&listener, tx.clone())
        );
        let _ = stale.send(());
        assert_eq!(second.next().await.unwrap(), None);
        c.start_foreground_sync().await.unwrap();
        assert_eq!(id, c.sup_state.lock().await.handle.as_ref().unwrap().id());
        let current = reads.recv().await.unwrap();
        let next = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(next.next().await.unwrap(), Some(Status::Scanning));
        current.send(()).unwrap();
        caught_up(&c).await;
        c.suspend().await;
        assert_eq!(next.next().await.unwrap(), None);
        assert!(matches!(
            c.request_sync(42).await,
            Err(TinkleError::NotConnected(_))
        ));
        let next = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(next.next().await.unwrap(), Some(Status::Unknown));
        c.resume().await;
        let (connected, resumed) = tokio::join!(c.reconnect(), accept(&listener, tx));
        connected.unwrap();
        assert_eq!(id, c.sup_state.lock().await.handle.as_ref().unwrap().id());
        let fresh = reads.recv().await.unwrap();
        assert_eq!(next.next().await.unwrap(), Some(Status::Scanning));
        fresh.send(()).unwrap();
        caught_up(&c).await;
        db.clear_principal("user:42").unwrap();
        assert_eq!(next.next().await.unwrap(), None);
        assert_eq!(c.cloud_sync_status().await, Status::Unknown);
        // The replacement cache on the same connection gets independent evidence.
        let rebuilt = reads.recv().await.unwrap();
        let fresh = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(fresh.next().await.unwrap(), Some(Status::Scanning));
        rebuilt.send(()).unwrap();
        assert_eq!(fresh.next().await.unwrap(), Some(Status::CaughtUp));
        assert_eq!(next.next().await.unwrap(), None);
        c.stop().await;
        assert_eq!(fresh.next().await.unwrap(), None);
        assert!(c.sup_state.lock().await.handle.is_none());
        host.close().await;
        replacement.close().await;
        resumed.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_status_logout_and_host_drop_wake_pending_offline_pulls() {
    for logout in [true, false] {
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let c = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(Storage::open_in_memory().unwrap()),
        );
        c.set_principal_user_id(42).await;
        let observer = c.subscribe_sync_status(42).await.unwrap();
        assert_eq!(observer.next().await.unwrap(), Some(Status::Unknown));
        let mut pending = Box::pin(observer.next());
        assert!(timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err());
        if logout {
            c.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
        } else {
            drop(c);
        }
        assert_eq!(timeout(PAGE_TIME, pending).await.unwrap().unwrap(), None);
        assert_eq!(observer.next().await.unwrap(), None);
    }
}
