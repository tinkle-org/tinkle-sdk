use super::*;
use crate::{
    session_review_tests::{accept_returning, support},
    Enrollment, InMemoryCursorStore, TrustSource,
};
use futures_util::poll;
use std::sync::atomic::Ordering;
use syntra_net::tcp::HostHandle;
use tokio::{net::TcpListener, time::timeout};

#[path = "../tests/support/account_overflow.rs"]
mod account_overflow;

#[path = "publication_viewer/access_tests.rs"]
mod access_tests;

const WAIT: std::time::Duration = std::time::Duration::from_secs(3);
const ID: i64 = i64::MAX - 1;

async fn setup(principal: i64, capacity: usize) -> (Client, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = support::config(listener.local_addr().unwrap());
    config.connection.notification_capacity = capacity;
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let source = TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    };
    let client = Client::new(config, source, InMemoryCursorStore::new());
    client.set_principal_user_id(principal).await;
    (client, listener)
}

async fn fixture(principal: i64, capacity: usize) -> (Client, HostHandle, TcpListener) {
    let (client, listener) = setup(principal, capacity).await;
    let (connected, host) = timeout(WAIT, async {
        tokio::join!(client.connect(), accept_returning(&listener))
    })
    .await
    .unwrap();
    connected.unwrap();
    (client, host, listener)
}

fn leaf(name: &str, value: impl Message) -> Vec<u8> {
    leaf_bytes(name, value.encode_to_vec())
}

fn leaf_bytes(name: &str, value: Vec<u8>) -> Vec<u8> {
    prost_types::Any {
        type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
        value,
    }
    .encode_to_vec()
}

fn removed(id: i64) -> Vec<u8> {
    leaf(
        "DailyRemoved",
        p::DailyRemoved {
            daily_id: id,
            revision: 2,
        },
    )
}

#[tokio::test]
async fn encrypted_mutation_replies_stop_matching_viewers_without_replay() {
    use p::update::Change;
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcResult},
        secure_channel as sc,
    };

    struct Keys;
    impl sc::KeyStore for Keys {
        fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
            Ok(sc::Secret32::new([9; 32]))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = access_tests::client(&dir, &listener).await;
    let accept = async {
        let mut security = support::server_security();
        security.mode = sc::Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let (stream, _) = listener.accept().await.unwrap();
        support::accept_with_security(stream, security, |req, _| async move {
            let update = |change| p::Update {
                change: Some(change),
            };
            let bytes = match req.method.as_str() {
                tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => vec![],
                socialservice::DELETE_DAILY => p::DeleteDailyResponse {
                    updates: vec![
                        update(Change::PostLikesChanged(p::PostLikesChanged {
                            post_id: ID,
                        })),
                        update(Change::DailyRemoved(p::DailyRemoved {
                            daily_id: ID,
                            revision: 2,
                        })),
                    ],
                }
                .encode_to_vec(),
                socialservice::DELETE_POST => p::DeletePostResponse {
                    updates: vec![update(Change::PostRemoved(p::PostRemoved {
                        post_id: ID,
                        revision: 3,
                    }))],
                }
                .encode_to_vec(),
                _ => panic!("unexpected RPC: {}", req.method),
            };
            Frame {
                version: 1,
                request_id: 1,
                body: Some(frame::Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(bytes)),
                })),
            }
        })
        .await
        .unwrap()
    };
    let (connected, host) = timeout(WAIT, async { tokio::join!(client.connect(), accept) })
        .await
        .unwrap();
    connected.unwrap();
    let watch = |kind, id| client.watch_publication_invalidation(42, kind, id).unwrap();
    let daily = watch(Kind::Daily, ID);
    let mut post = Box::pin(watch(Kind::Post, ID));
    let mut other = Box::pin(watch(Kind::Daily, ID - 1));
    let cursor = client.target_cursor("target:user:7").await;
    let social = client.social();
    let reply = social
        .delete_daily(p::DeleteDailyRequest {
            daily_id: ID,
            request_id: "11111111-1111-4111-8111-111111111111".into(),
        })
        .await
        .unwrap();
    assert!(reply.updates.is_empty());
    assert!(poll!(Box::pin(daily)).is_ready());
    assert!(poll!(&mut post).is_pending());
    let mut fresh = Box::pin(watch(Kind::Daily, ID));
    social
        .delete_post(p::DeletePostRequest {
            post_id: ID,
            request_id: "22222222-2222-4222-8222-222222222222".into(),
        })
        .await
        .unwrap();
    assert!(poll!(&mut post).is_ready());
    assert!(poll!(&mut other).is_pending());
    assert!(poll!(&mut fresh).is_pending());
    assert_eq!(client.target_cursor("target:user:7").await, cursor);
    let sql = rusqlite::Connection::open(dir.path().join("cache")).unwrap();
    assert_eq!(
        sql.query_row(
            "SELECT count(*) FROM publication_access_v1 WHERE principal='user:42' AND item=?
             AND ((kind=1 AND removed=X'0000000000000002') OR (kind=2 AND removed=X'0000000000000003'))",
            [ID],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert!(poll!(Box::pin(client.next_event())).is_pending());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn encrypted_leaves_stop_only_matching_viewers_even_before_first_poll() {
    let (client, host, _) = fixture(42, 256).await;
    let watch = |kind, id| client.watch_publication_invalidation(42, kind, id).unwrap();
    let daily = watch(Kind::Daily, ID);
    let second = watch(Kind::Daily, ID);
    let mut post = Box::pin(watch(Kind::Post, ID));
    let mut other = Box::pin(watch(Kind::Daily, ID - 1));
    let cursor = client.target_cursor("target:user:7").await;
    host.host.notify(removed(ID)).await.unwrap();
    timeout(WAIT, daily).await.unwrap();
    timeout(WAIT, second).await.unwrap();
    assert!(poll!(&mut post).is_pending());
    assert!(poll!(&mut other).is_pending());

    let private = p::PostChanged {
        post: Some(p::Post {
            post_id: ID,
            author_id: 42,
            revision: 3,
            audience: Some(p::SocialAudience {
                mode: 2,
                user_ids: vec![7],
            }),
            caption: Some(p::SocialCaption {
                text: "private".into(),
                ..Default::default()
            }),
            media: vec![p::SocialMedia {
                file_id: 123,
                ..Default::default()
            }],
            ..Default::default()
        }),
    };
    host.host
        .notify(leaf("PostChanged", private))
        .await
        .unwrap();
    timeout(WAIT, post).await.unwrap();
    assert!(poll!(&mut other).is_pending());
    assert_eq!(client.target_cursor("target:user:7").await, cursor);
    assert!(poll!(Box::pin(client.next_event())).is_pending());
    let gap = leaf("ReconciliationRequired", p::ReconciliationRequired {});
    host.host.notify(gap).await.unwrap();
    timeout(WAIT, other).await.unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn unrelated_hints_do_not_reach_the_viewer() {
    let (client, host, _) = fixture(42, 256).await;
    let watch = |kind| client.watch_publication_invalidation(42, kind, ID).unwrap();
    let mut daily = Box::pin(watch(Kind::Daily));
    let post = watch(Kind::Post);
    let removal = p::DailyRemoved {
        daily_id: ID,
        revision: 1,
    };
    let update = p::Update {
        change: Some(p::update::Change::DailyRemoved(removal)),
    };
    for ignored in [
        removal.encode_to_vec(),
        leaf("Update", update),
        leaf("other.DailyRemoved", removal),
        vec![255],
        prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.Other".into(),
            value: removed(ID),
        }
        .encode_to_vec(),
        leaf("DailySeenChanged", p::DailySeenChanged { daily_id: ID }),
        leaf(
            "DailyAvailabilityChanged",
            p::DailyAvailabilityChanged { user_id: ID },
        ),
        leaf("PostLikesChanged", p::PostLikesChanged { post_id: ID }),
        leaf_bytes("SessionChanged", vec![255]),
        leaf_bytes("ConfigurationChanged", vec![255]),
        leaf_bytes("MessageChanged", vec![255]),
        prost_types::Any {
            type_url: "other.example/tinkle.v1.DailyRemoved".into(),
            value: vec![255],
        }
        .encode_to_vec(),
    ] {
        host.host.notify(ignored).await.unwrap();
    }
    // An ordered barrier on the same pump avoids inferring absence from a sleep.
    let barrier = p::PostRemoved {
        post_id: ID,
        revision: 1,
    };
    host.host
        .notify(leaf("PostRemoved", barrier))
        .await
        .unwrap();
    timeout(WAIT, post).await.unwrap();
    assert!(poll!(&mut daily).is_pending());
    let change = p::DailyChanged {
        daily: Some(p::Daily {
            daily_id: ID,
            author_id: 7,
            revision: 1,
            ..Default::default()
        }),
    };
    host.host
        .notify(leaf("DailyChanged", change))
        .await
        .unwrap();
    timeout(WAIT, daily).await.unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn malformed_recognized_hints_stop_all_armed_viewers_before_first_poll() {
    let (client, host, _) = fixture(42, 256).await;
    let watch = |kind| client.watch_publication_invalidation(42, kind, ID).unwrap();
    let malformed = |name| leaf_bytes(name, vec![255]);
    let mut truncated = removed(1);
    truncated.pop();
    let mut trailing_garbage = removed(1);
    trailing_garbage.push(255);
    let publication_losses = [
        malformed("DailyRemoved"),
        malformed("PostRemoved"),
        malformed("DailyChanged"),
        malformed("PostChanged"),
        truncated,
        trailing_garbage,
        removed(-1),
        leaf(
            "PostRemoved",
            p::PostRemoved {
                post_id: 1,
                revision: 0,
            },
        ),
        leaf("DailyChanged", p::DailyChanged::default()),
        leaf("PostChanged", p::PostChanged::default()),
    ];
    for payload in publication_losses {
        let daily = watch(Kind::Daily);
        let post = watch(Kind::Post);
        host.host.notify(payload).await.unwrap();
        timeout(WAIT, daily).await.unwrap();
        timeout(WAIT, post).await.unwrap();
    }
    let manager = client.live_mgr().await.unwrap();
    let generation = client.session_generation().unwrap();
    let hint_revision = manager.cloud_hints.load(Ordering::SeqCst);
    let daily = watch(Kind::Daily);
    let post = watch(Kind::Post);
    host.host
        .notify(malformed("ReconciliationRequired"))
        .await
        .unwrap();
    timeout(WAIT, daily).await.unwrap();
    timeout(WAIT, post).await.unwrap();
    assert!(generation.account_updates.queues_empty());
    assert_eq!(manager.cloud_hints.load(Ordering::SeqCst), hint_revision);
    assert!(poll!(Box::pin(client.next_event())).is_pending());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn admission_and_revocation_require_the_exact_active_owner_and_source() {
    for principal in [0, 43, 42] {
        let (client, host, _) = fixture(principal, 256).await;
        let watch = |owner, id| client.watch_publication_invalidation(owner, Kind::Post, id);
        assert!(watch(43, ID).is_err());
        assert!(watch(42, 0).is_err());
        if principal == 42 {
            let stop = watch(42, ID).unwrap();
            client.invalidate_retirement_binding().await;
            timeout(WAIT, stop).await.unwrap();
            assert!(client.is_connected().await);
        }
        assert!(watch(42, ID).is_err());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn reconnect_cannot_move_a_watcher_or_deliver_an_old_wake_to_the_new_socket() {
    let (client, host, listener) = fixture(42, 256).await;
    let watch = || client.watch_publication_invalidation(42, Kind::Daily, ID);
    let old = watch().unwrap();
    let old_generation = client.session_generation().unwrap();
    let old_caller = client
        .for_application_scope(client.reconcile_epoch(), old_generation.source_revision)
        .for_session_generation(old_generation.clone());
    let queued = watch().unwrap();
    host.host.notify(removed(ID)).await.unwrap();
    timeout(WAIT, queued).await.unwrap();
    let retired = watch().unwrap();
    let (connected, replacement) = timeout(WAIT, async {
        tokio::join!(client.reconnect(), accept_returning(&listener))
    })
    .await
    .unwrap();
    connected.unwrap();
    let mut fresh = Box::pin(watch().unwrap());
    timeout(WAIT, old).await.unwrap();
    timeout(WAIT, retired).await.unwrap();
    assert!(old_caller
        .watch_publication_invalidation(42, Kind::Daily, ID)
        .is_err());
    old_caller
        .invalidate_publication_viewers(&[p::Update {
            change: Some(Change::DailyRemoved(p::DailyRemoved {
                daily_id: ID,
                revision: 3,
            })),
        }])
        .await;
    client.session_state.denial(old_generation);
    assert!(poll!(&mut fresh).is_pending());
    client
        .session_state
        .denial(client.session_generation().unwrap());
    timeout(WAIT, fresh).await.unwrap();
    assert!(client.is_connected().await);
    assert!(watch().is_err());
    client.close().await;
    host.close().await;
    replacement.close().await;
}

#[tokio::test]
async fn reply_hints_require_the_original_scope_and_fail_closed_on_recognized_loss() {
    let (client, host, _) = fixture(42, 256).await;
    let generation = client.session_generation().unwrap();
    let (epoch, revision) = client.transfer_application_fence().unwrap();
    let caller = client.for_session_generation(generation);
    let watch = |kind| client.watch_publication_invalidation(42, kind, ID).unwrap();
    for change in [
        Change::PostRemoved(p::PostRemoved::default()),
        Change::DailyChanged(p::DailyChanged::default()),
        Change::ReconciliationRequired(p::ReconciliationRequired {}),
    ] {
        let entries = [p::Update {
            change: Some(change),
        }];
        let mut daily = Box::pin(watch(Kind::Daily));
        let post = watch(Kind::Post);
        for (e, r) in [(epoch + 1, revision), (epoch, revision + 1)] {
            caller
                .for_application_scope(e, r)
                .invalidate_publication_viewers(&entries)
                .await;
            assert!(poll!(&mut daily).is_pending());
        }
        caller
            .for_application_scope(epoch, revision)
            .invalidate_publication_viewers(&entries)
            .await;
        assert!(poll!(&mut daily).is_ready());
        assert!(poll!(Box::pin(post)).is_ready());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn slow_viewer_revokes_on_unrelated_overflow_and_live_peer_loss_ends_a_new_watch() {
    let (client, host, _) = fixture(42, 256).await;
    let watch = || {
        client
            .watch_publication_invalidation(42, Kind::Post, ID)
            .unwrap()
    };
    let slow = watch();
    let barrier = client
        .watch_publication_invalidation(42, Kind::Daily, 40)
        .unwrap();
    for id in 1..=40 {
        host.host.notify(removed(id)).await.unwrap();
    }
    timeout(WAIT, barrier).await.unwrap();
    timeout(WAIT, slow).await.unwrap();
    let (conn, _) = client.live_conn().await.unwrap();
    assert_eq!(conn.notification_loss(), (0, 0));
    let mut fresh = Box::pin(watch());
    assert!(poll!(&mut fresh).is_pending());
    host.close().await;
    timeout(WAIT, fresh).await.unwrap();
    client.close().await;
}

#[tokio::test]
async fn silent_owner_withdrawal_ends_a_pending_viewer() {
    for switch in [true, false] {
        let (client, host, _) = fixture(42, 256).await;
        let stop = client
            .watch_publication_invalidation(42, Kind::Daily, ID)
            .unwrap();
        tokio::pin!(stop);
        assert!(poll!(&mut stop).is_pending());
        if switch {
            client.set_principal_user_id(43).await;
        } else {
            client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
        }
        timeout(WAIT, stop).await.unwrap();
        assert!(client
            .watch_publication_invalidation(42, Kind::Daily, ID)
            .is_err());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn transport_drop_revokes_without_another_hint_and_pump_keeps_running() {
    use syntra_core::proto::{frame, Frame, Notification};
    let (client, host, _) = fixture(42, 1).await;
    let (conn, _) = client.live_conn().await.unwrap();
    let generation = client.session_generation().unwrap();
    assert!(!generation.account_updates.full_withdrawal_pending());
    let version = client.version().await.unwrap();
    let stop = client
        .watch_publication_invalidation(42, Kind::Post, ID)
        .unwrap();
    // Fill the real bounded runtime queue before yielding to the single-threaded pump.
    for payload in [removed(1), removed(2)] {
        let frame = Frame {
            version,
            request_id: 0,
            body: Some(frame::Body::Notification(Notification { payload })),
        };
        conn.ingest(&frame.encode_to_vec()).await;
    }
    assert_eq!(conn.notification_loss().0, 1);
    timeout(WAIT, stop).await.unwrap();
    // This fixture has no SQLite reader, so both repair demands remain inspectable.
    assert!(generation.account_updates.full_withdrawal_pending());
    let fresh = client
        .watch_publication_invalidation(42, Kind::Daily, ID)
        .unwrap();
    host.host.notify(removed(ID)).await.unwrap();
    timeout(WAIT, fresh).await.unwrap();
    assert!(client.is_connected().await);
    client.close().await;
    host.close().await;
}
