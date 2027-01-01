use super::*;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcResult},
    secure_channel as sc,
};
use tokio::sync::{mpsc, oneshot};

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        Ok(sc::Secret32::new([9; 32]))
    }
}

type Replies = mpsc::Receiver<(&'static str, oneshot::Sender<Outcome>)>;

pub(super) async fn client(dir: &tempfile::TempDir, listener: &TcpListener) -> Client {
    let db = crate::Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(db),
    );
    client.set_principal_user_id(42).await;
    client
}

async fn open(dir: &tempfile::TempDir) -> (Client, HostHandle, Replies) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(dir, &listener).await;
    let (tx, replies) = mpsc::channel(2);
    let server = async {
        let mut security = support::server_security();
        security.mode = sc::Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let outcome = match r.method.as_str() {
                    tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => {
                        Outcome::Payload(vec![])
                    }
                    tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                        p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(&*r.payload).unwrap().sequence,
                        }
                        .encode_to_vec(),
                    ),
                    socialservice::GET_POST | socialservice::GET_DAILY => {
                        let method = if r.method == socialservice::GET_POST {
                            assert_eq!(
                                r.payload,
                                p::GetPostRequest { post_id: ID }.encode_to_vec()
                            );
                            socialservice::GET_POST
                        } else {
                            assert_eq!(
                                r.payload,
                                p::GetDailyRequest { daily_id: ID }.encode_to_vec()
                            );
                            socialservice::GET_DAILY
                        };
                        let (reply, wait) = oneshot::channel();
                        tx.send((method, reply)).await.unwrap();
                        wait.await.unwrap_or(Outcome::Payload(vec![]))
                    }
                    other => panic!("unexpected RPC: {other}"),
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (connected, host) = timeout(WAIT, async { tokio::join!(client.connect(), server) })
        .await
        .unwrap();
    connected.unwrap();
    (client, host, replies)
}

fn media() -> p::SocialMedia {
    p::SocialMedia {
        file_id: 123,
        thumbnail: Some(p::Thumbnail {
            file_id: 124,
            width: 10,
            height: 10,
        }),
        kind: Some(p::social_media::Kind::Video(p::VideoMetadata {
            width: 100,
            height: 100,
            duration_ms: 1000,
            codec: Some("h264".into()),
            validation: Some(p::MediaValidation {
                profile: 3,
                version: 1,
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn post(id: i64, revision: u64) -> Outcome {
    Outcome::Payload(
        p::GetPostResponse {
            post: Some(p::Post {
                post_id: id,
                revision,
                author_id: 7,
                media: vec![media()],
                published_at: Some(prost_types::Timestamp {
                    seconds: 1700000000,
                    nanos: 0,
                }),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
    )
}

fn daily(author: i64, revision: u64, published: i64) -> Outcome {
    let time = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
    Outcome::Payload(
        p::GetDailyResponse {
            daily: Some(p::Daily {
                daily_id: ID,
                revision,
                author_id: author,
                media: Some(media()),
                published_at: time(published),
                expires_at: time(published + 86400),
                audience: (author == 42).then_some(p::SocialAudience {
                    mode: 3,
                    user_ids: vec![],
                }),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
    )
}

async fn read(
    client: &Client,
    replies: &mut Replies,
    kind: Kind,
    file: i64,
    outcome: Outcome,
) -> Result<PublicationFile, TinkleError> {
    let (result, ()) = timeout(WAIT, async {
        tokio::join!(client.publication_file(42, kind, ID, file), async {
            let (method, reply) = replies.recv().await.unwrap();
            assert_eq!(
                method,
                if kind == Kind::Daily {
                    socialservice::GET_DAILY
                } else {
                    socialservice::GET_POST
                }
            );
            reply.send(outcome).unwrap();
        })
    })
    .await
    .unwrap();
    result
}

#[tokio::test]
async fn held_removals_fence_only_the_matching_kind_and_item() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut replies) = open(&dir).await;
    let mut held = read(&client, &mut replies, Kind::Post, 123, post(ID, 1))
        .await
        .unwrap();
    let mut caller = client.for_session_generation(client.session_generation().unwrap());
    let entries = [
        p::Update {
            change: Some(Change::DailyRemoved(p::DailyRemoved {
                daily_id: ID,
                revision: 2,
            })),
        },
        p::Update {
            change: Some(Change::PostRemoved(p::PostRemoved {
                post_id: ID - 1,
                revision: 2,
            })),
        },
    ];
    // Park only the writer, not the readers queued on the client's normal DB lock.
    caller.checkpoint_save = Arc::default();
    let lock = caller.checkpoint_save.lock().await;
    let mut removal = Box::pin(caller.invalidate_publication_viewers(&entries));
    assert!(poll!(&mut removal).is_pending());
    for (kind, item) in [(Kind::Daily, ID), (Kind::Post, ID - 1)] {
        assert!(matches!(
            poll!(Box::pin(client.publication_file(42, kind, item, 123))),
            std::task::Poll::Ready(Err(_))
        ));
    }
    held.check().await.unwrap();
    assert!(replies.try_recv().is_err());
    let mut fresh = read(&client, &mut replies, Kind::Post, 124, post(ID, 1))
        .await
        .unwrap();
    drop(lock);
    timeout(WAIT, removal).await.unwrap();
    held.check().await.unwrap();
    fresh.check().await.unwrap();
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn unwatched_removal_and_reply_floor_survive_reopen_without_a_recipient_cut() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (client, host, _) = open(&dir).await;
        host.host.notify(removed(ID)).await.unwrap();
        let barrier = client
            .watch_publication_invalidation(42, Kind::Post, 1)
            .unwrap();
        host.host
            .notify(leaf(
                "PostRemoved",
                p::PostRemoved {
                    post_id: 1,
                    revision: 1,
                },
            ))
            .await
            .unwrap();
        timeout(WAIT, barrier).await.unwrap();
        let caller = client.for_session_generation(client.session_generation().unwrap());
        caller
            .invalidate_publication_viewers(&[
                p::Update {
                    change: Some(Change::ReconciliationRequired(p::ReconciliationRequired {})),
                },
                p::Update {
                    change: Some(Change::PostRemoved(p::PostRemoved {
                        post_id: ID,
                        revision: u64::MAX - 1,
                    })),
                },
                p::Update {
                    change: Some(Change::PostRemoved(p::PostRemoved {
                        post_id: ID,
                        revision: 1,
                    })),
                },
            ])
            .await;
        client.close().await;
        host.close().await;
    }
    let (client, host, mut replies) = open(&dir).await;
    let sql = rusqlite::Connection::open(dir.path().join("cache")).unwrap();
    assert_eq!(
        sql.query_row("SELECT count(*) FROM recipient_updates_v1", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    for revision in [1, 2] {
        assert!(read(
            &client,
            &mut replies,
            Kind::Daily,
            123,
            daily(42, revision, 1700000000)
        )
        .await
        .is_err());
    }
    let mut archive = read(
        &client,
        &mut replies,
        Kind::Daily,
        123,
        daily(42, 3, 1700000000),
    )
    .await
    .unwrap();
    assert_eq!(archive.expires_at, None);
    assert!(archive.video);
    assert!(read(
        &client,
        &mut replies,
        Kind::Post,
        124,
        post(ID, u64::MAX - 1)
    )
    .await
    .is_err());
    let mut thumb = read(&client, &mut replies, Kind::Post, 124, post(ID, u64::MAX))
        .await
        .unwrap();
    assert_eq!(thumb.revision, u64::MAX);
    assert!(!thumb.video);
    thumb.check().await.unwrap();
    archive.check().await.unwrap();
    client
        .sqlite_storage()
        .unwrap()
        .clear_principal("user:42")
        .unwrap();
    assert!(thumb.check().await.is_err());
    assert_eq!(
        sql.query_row("SELECT count(*) FROM publication_access_v1", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn a_gap_retires_active_daily_delivery_and_requires_a_new_exact_read() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut replies) = open(&dir).await;
    let published = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 10;
    let mut active = read(
        &client,
        &mut replies,
        Kind::Daily,
        123,
        daily(7, 1, published),
    )
    .await
    .unwrap();
    assert_eq!(active.expires_at, Some(published + 86400));
    let gap = client
        .watch_publication_invalidation(42, Kind::Daily, ID)
        .unwrap();
    host.host
        .notify(leaf("ReconciliationRequired", p::ReconciliationRequired {}))
        .await
        .unwrap();
    timeout(WAIT, gap).await.unwrap();
    assert!(active.check().await.is_err());
    let mut fresh = read(
        &client,
        &mut replies,
        Kind::Daily,
        124,
        daily(7, 1, published),
    )
    .await
    .unwrap();
    assert!(!fresh.video);
    fresh.check().await.unwrap();
    client.set_principal_user_id(43).await;
    assert!(fresh.check().await.is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn daily_deadline_survives_a_detached_wait_and_needs_no_live_hint() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut replies) = open(&dir).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let mut active = read(
        &client,
        &mut replies,
        Kind::Daily,
        123,
        daily(7, 1, now - 86400 + 20),
    )
    .await
    .unwrap();
    tokio::time::pause();
    assert!(poll!(Box::pin(active.invalidated())).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(21)).await;
    timeout(WAIT, active.invalidated()).await.unwrap();
    tokio::time::resume();
    assert!(client.is_connected().await);
    assert!(active.check().await.is_err());
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_read_denial_and_changed_identity_cannot_release_files() {
    let dir = tempfile::tempdir().unwrap();
    let (client, host, mut replies) = open(&dir).await;
    let (held, ()) = timeout(WAIT, async {
        tokio::join!(client.publication_file(42, Kind::Post, ID, 123), async {
            let (_, reply) = replies.recv().await.unwrap();
            let watch = client
                .watch_publication_invalidation(42, Kind::Post, ID)
                .unwrap();
            host.host
                .notify(leaf(
                    "PostRemoved",
                    p::PostRemoved {
                        post_id: ID,
                        revision: 1,
                    },
                ))
                .await
                .unwrap();
            watch.await;
            let _ = reply.send(post(ID, 2));
        })
    })
    .await
    .unwrap();
    assert!(held.is_err());
    assert!(
        read(&client, &mut replies, Kind::Post, 123, post(ID - 1, 2))
            .await
            .is_err()
    );
    assert!(read(&client, &mut replies, Kind::Post, 125, post(ID, 2))
        .await
        .is_err());
    assert!(read(
        &client,
        &mut replies,
        Kind::Daily,
        123,
        daily(7, 2, 1700000000)
    )
    .await
    .is_err());
    let mut main = read(&client, &mut replies, Kind::Post, 123, post(ID, 3))
        .await
        .unwrap();
    let denied = Outcome::Error(RpcError {
        code: crate::ErrorCode::PermissionDenied as i32,
        message: "private".into(),
    });
    assert!(read(&client, &mut replies, Kind::Post, 123, denied)
        .await
        .is_err());
    assert!(main.check().await.is_err());
    assert!(main.check().await.is_err());
    let mut retry = Box::pin(client.publication_file(42, Kind::Post, ID, 123));
    let result = timeout(WAIT, async {
        tokio::select! {
            biased;
            result = &mut retry => result,
            call = replies.recv() => {
                let (method, reply) = call.unwrap();
                assert_eq!(method, socialservice::GET_POST);
                reply.send(post(ID, 2)).unwrap();
                retry.await
            }
        }
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(replies.try_recv().is_err());
    client.close().await;
    host.close().await;
    let (client, host, mut replies) = open(&dir).await;
    assert!(read(&client, &mut replies, Kind::Post, 123, post(ID, 2))
        .await
        .is_err());
    client.close().await;
    host.close().await;
}
