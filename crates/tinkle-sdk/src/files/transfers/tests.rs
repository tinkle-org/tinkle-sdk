use super::*;
use crate::{session_review_tests::support, Enrollment, UploadParams};
use crate::{ChatId, MediaReference};
use prost::Message;
use std::time::Duration;
use syntra_core::{
    proto::{frame::Body, rpc_result::Outcome, Frame, RpcError, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::{
    methods::{accountservice, connectionservice},
    proto as p,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        Ok(sc::Secret32::new([9; 32]))
    }
}

const OWNER: i64 = 42;
const SOURCE: &[u8] = &[7; 65537];
const SESSION: &str = "original-upload";
const BUDGET: Duration = Duration::from_secs(8);
type Request = (String, Vec<u8>, oneshot::Sender<Outcome>);

struct Peer {
    client: Client,
    calls: mpsc::Receiver<Request>,
    server: tokio::task::JoinHandle<()>,
}

impl Peer {
    async fn new(db: Arc<Storage>, online: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(OWNER);
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db,
        );
        client.set_principal_user_id(OWNER).await;
        let (send, calls) = mpsc::channel(16);
        let server = tokio::spawn(async move {
            let mut live = Vec::new();
            loop {
                let mut security = support::server_security();
                security.mode = sc::Mode::Returning;
                security.store = Some(Arc::new(Keys));
                let send = send.clone();
                let host = support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let send = send.clone();
                        async move {
                            let outcome = match req.method.as_str() {
                                accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                                connectionservice::KEEP_ALIVE => Outcome::Payload(
                                    p::KeepAliveResponse {
                                        sequence: p::KeepAliveRequest::decode(&*req.payload)
                                            .unwrap()
                                            .sequence,
                                    }
                                    .encode_to_vec(),
                                ),
                                _ => {
                                    let (tx, rx) = oneshot::channel();
                                    send.send((req.method, req.payload, tx)).await.unwrap();
                                    rx.await.unwrap_or_else(|_| unavailable())
                                }
                            };
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(Body::Result(RpcResult {
                                    outcome: Some(outcome),
                                })),
                            }
                        }
                    },
                )
                .await
                .unwrap();
                live.push(host);
            }
        });
        if online {
            client.connect().await.unwrap();
        }
        Self {
            client,
            calls,
            server,
        }
    }

    async fn request<M: Message + Default>(
        &mut self,
        method: &str,
    ) -> (M, oneshot::Sender<Outcome>) {
        let (path, bytes, tx) = timeout(BUDGET, self.calls.recv()).await.unwrap().unwrap();
        assert_eq!(path, method);
        (M::decode(&*bytes).unwrap(), tx)
    }

    async fn begin(&mut self) {
        let (q, tx) = self
            .request::<p::BeginUploadRequest>(rpc::BEGIN_UPLOAD)
            .await;
        assert_eq!(q.size_bytes, SOURCE.len() as i64);
        assert_eq!(q.idempotency_key, "original");
        answer(
            tx,
            p::BeginUploadResponse {
                upload_id: SESSION.into(),
                part_size_bytes: Some(65536),
                max_parallel_parts: Some(1),
                status: UploadStatus::Active as i32,
                expires_at: expiry(),
                file: None,
            },
        );
    }

    async fn status(&mut self, expected: Option<&str>) -> oneshot::Sender<Outcome> {
        let (q, tx) = self
            .request::<p::GetUploadStatusRequest>(rpc::GET_UPLOAD_STATUS)
            .await;
        assert_eq!(q.upload_id, SESSION);
        assert_eq!(q.page_token.as_deref(), expected);
        tx
    }

    async fn started(&mut self) -> FileTransfer {
        let token = CancelToken::new();
        let task = start(&self.client, token.clone());
        self.begin().await;
        answer(self.status(None).await, active());
        let (part, _reply) = self.request::<p::UploadPartRequest>(rpc::UPLOAD_PART).await;
        assert_eq!(part.upload_id, SESSION);
        assert_eq!(part.part_index, 0);
        assert_eq!(part.data.as_ref(), &SOURCE[..65536]);
        assert_eq!(
            part.sha256.unwrap().as_ref(),
            crate::sha256(&SOURCE[..65536])
        );
        token.cancel();
        assert!(task.await.unwrap().is_err());
        let snapshot = self.client.local_transfers(OWNER).await.unwrap();
        assert_eq!(snapshot.transfers.len(), 1);
        assert!(self.calls.try_recv().is_err());
        snapshot.transfers.into_iter().next().unwrap()
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn start(
    client: &Client,
    token: CancelToken,
) -> tokio::task::JoinHandle<Result<p::FileInfo, TinkleError>> {
    let manager = client.upload_manager();
    tokio::spawn(async move {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), SOURCE).unwrap();
        manager
            .upload_path(
                UploadParams::new("original".into(), SOURCE.len()),
                file.path(),
                Some(token),
            )
            .await
    })
}
fn answer(tx: oneshot::Sender<Outcome>, body: impl Message) {
    tx.send(Outcome::Payload(body.encode_to_vec())).unwrap();
}
fn unavailable() -> Outcome {
    Outcome::Error(RpcError {
        code: 14,
        message: "unconfirmed".into(),
    })
}
fn expiry() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 2_000_000_000,
        nanos: 0,
    })
}
fn active() -> p::GetUploadStatusResponse {
    p::GetUploadStatusResponse {
        status: 1,
        part_size_bytes: Some(65536),
        size_bytes: SOURCE.len() as i64,
        expires_at: expiry(),
        received_ranges: vec![p::PartIndexRange {
            start_index: 1,
            end_index: 2,
        }],
        ..Default::default()
    }
}
fn complete() -> p::FileInfo {
    p::FileInfo {
        file_id: 77,
        size_bytes: SOURCE.len() as i64,
        sha256: crate::sha256(SOURCE).to_vec().into(),
        ..Default::default()
    }
}

fn message_reference() -> MediaReference {
    MediaReference::Message {
        chat: ChatId::Room(7),
        message_id: 8,
    }
}

fn seed(db: &Storage, revision: i64) {
    let key = "target:room:7";
    let message = p::Message {
        target: Some(crate::client::parse_target_key(key).unwrap()),
        message_id: 8,
        from_id: 2,
        body_revision: Some(revision),
        accept_seq: Some(1),
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 76 + revision,
                representation_revision: Some(revision as u64),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let ops = crate::cache_projector::project_message_to_ops(key, &message).unwrap();
    let scope = db.capture_message_scope("user:42", key).unwrap();
    db.apply_journal_page_with_scope("user:42", key, &ops, revision, &scope)
        .unwrap();
}

impl Peer {
    async fn file(&mut self, reference: p::file_access_context::Reference, deny_last: bool) {
        let tx = self.hold_delivery(reference).await;
        if deny_last {
            tx.send(Outcome::Error(RpcError {
                code: 5,
                message: "unavailable".into(),
            }))
            .unwrap();
        } else {
            answer(tx, file_info());
        }
    }

    async fn hold_delivery(
        &mut self,
        reference: p::file_access_context::Reference,
    ) -> oneshot::Sender<Outcome> {
        let context = Some(p::FileAccessContext {
            reference: Some(reference),
        });
        answer(self.file_request(context).await, file_info());
        for offset in [0usize, 65536] {
            let (part, tx) = self
                .request::<p::DownloadPartRequest>(rpc::DOWNLOAD_PART)
                .await;
            assert_eq!(part.file_access_context, context);
            assert_eq!(part.file_id, 77);
            assert_eq!(part.limit, 65536);
            assert_eq!(part.offset, offset as i64);
            let end = (offset + 65536).min(SOURCE.len());
            answer(
                tx,
                p::DownloadPartResponse {
                    data: SOURCE[offset..end].to_vec().into(),
                    offset: part.offset,
                    eof: end == SOURCE.len(),
                },
            );
        }
        self.file_request(context).await
    }

    async fn file_request(
        &mut self,
        context: Option<p::FileAccessContext>,
    ) -> oneshot::Sender<Outcome> {
        let (q, tx) = self
            .request::<p::GetFileInfoRequest>(rpc::GET_FILE_INFO)
            .await;
        assert_eq!(q.file_id, 77);
        assert_eq!(q.file_access_context, context);
        tx
    }

    async fn message(&mut self) {
        self.file(
            p::file_access_context::Reference::Message(p::MessageFileReference {
                target: Some(crate::client::parse_target_key("target:room:7").unwrap()),
                message_id: 8,
            }),
            false,
        )
        .await;
    }
}

fn file_info() -> p::GetFileInfoResponse {
    p::GetFileInfoResponse {
        file: Some(complete()),
        max_download_part_bytes: Some(65536),
    }
}

#[tokio::test]
async fn explicit_viewer_rechecks_local_message_and_releases_copy_on_replacement() {
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Storage::open(dir.path().join("db").to_str().unwrap()).unwrap());
        let mut peer = Peer::new(db.clone(), true).await;
        let c = peer.client.clone();
        assert!(matches!(
            c.open_media(OWNER, message_reference(), CancelToken::new())
                .await,
            Err(TinkleError::Sync(message)) if message == "media is unavailable"
        ));
        assert!(peer.calls.try_recv().is_err());
        seed(&db, 1);
        let (opened, ()) = tokio::join!(
            Box::pin(c.open_media(OWNER, message_reference(), CancelToken::new())),
            peer.message()
        );
        let lease = opened.unwrap();
        assert_eq!(lease.size(), SOURCE.len() as u64);
        assert!(!lease.video());
        assert!(lease.uri().starts_with("tinkle-media://"));
        assert!(lease.claim("file:///foreign").await.is_err());
        let path = lease.claim(lease.uri()).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), SOURCE);
        assert!(lease.claim(lease.uri()).await.is_err());
        let mut wait = Box::pin(lease.wait_for_invalidation());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        assert!(lease.wait_for_invalidation().await.is_err());
        seed(&db, 2);
        wait.await.unwrap();
        assert!(!lease.is_current());
        assert!(!path.exists());
        assert!(peer.calls.try_recv().is_err());
        c.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_download_and_offline_trim_never_confuse_completion_with_access() {
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let mut peer = Peer::new(open(), true).await;
        seed(&peer.client.sqlite_storage().unwrap(), 1);
        let c = peer.client.clone();
        let (downloaded, ()) = tokio::join!(
            Box::pin(c.download_media(OWNER, message_reference(), CancelToken::new())),
            peer.message()
        );
        assert_eq!(downloaded.unwrap(), SOURCE.len() as u64);
        let row = &c.local_transfers(OWNER).await.unwrap().transfers[0];
        assert!(row.available);
        assert_eq!(row.representation_revision, Some(1));
        c.close().await;
        drop((c, peer));
        let mut offline = Peer::new(open(), false).await;
        let c = &offline.client;
        assert!(c.local_transfers(OWNER).await.unwrap().transfers[0].available);
        assert!(c
            .open_media(OWNER, message_reference(), CancelToken::new())
            .await
            .is_err());
        assert_eq!(c.trim_media_cache(OWNER, 0).await.unwrap(), 65537);
        let row = &c.local_transfers(OWNER).await.unwrap().transfers[0];
        assert!(!row.available);
        assert_eq!(row.phase, TransferPhase::Complete);
        assert!(offline.calls.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn profile_room_and_sticker_have_independent_last_range_rechecks() {
    use p::file_access_context::Reference;
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let client = peer.client.clone();
        for request in [
            MediaReference::ProfilePhoto {
                user_id: 10,
                photo_id: 11,
            },
            MediaReference::RoomPhoto {
                room_id: 7,
                photo_id: 11,
            },
            MediaReference::Sticker {
                asset_id: 88,
                version: u64::MAX,
            },
        ] {
            let (result, ()) = tokio::join!(
                Box::pin(client.open_media(OWNER, request, CancelToken::new())),
                async {
                    let expected = match request {
                        MediaReference::ProfilePhoto { user_id, photo_id } => {
                            let (q, reply) = peer
                                .request::<p::GetProfilePhotosRequest>(
                                    accountservice::GET_PROFILE_PHOTOS,
                                )
                                .await;
                            assert_eq!(q.user_id, Some(user_id));
                            answer(
                                reply,
                                p::GetProfilePhotosResponse {
                                    photos: vec![p::ProfilePhoto {
                                        user_id,
                                        photo_id,
                                        file_id: 77,
                                        representation_revision: Some(7),
                                        ..Default::default()
                                    }],
                                    selected_photo_id: Some(photo_id),
                                    gallery_revision: None,
                                },
                            );
                            Reference::ProfilePhoto(p::ProfilePhotoReference { user_id, photo_id })
                        }
                        MediaReference::RoomPhoto { room_id, photo_id } => {
                            let (q, reply) = peer
                                .request::<p::GetChannelsRequest>(
                                    tinkle_sdk_schema::methods::channelsservice::GET_CHANNELS,
                                )
                                .await;
                            assert_eq!(q.channel_ids, [room_id]);
                            answer(
                                reply,
                                p::GetChannelsResponse {
                                    chats: vec![p::Chat {
                                        chat_id: room_id,
                                        chat_type: 2,
                                        photo: Some(p::ChatPhoto {
                                            photo_id,
                                            file_id: 77,
                                            representation_revision: Some(9),
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    }],
                                },
                            );
                            Reference::ChatPhoto(p::ChatPhotoReference {
                                chat_id: room_id,
                                photo_id,
                            })
                        }
                        MediaReference::Sticker { asset_id, version } => {
                            let (q, reply) = peer
                                .request::<p::GetStickerAssetsRequest>(
                                    tinkle_sdk_schema::methods::stickersservice::GET_STICKER_ASSETS,
                                )
                                .await;
                            assert_eq!(
                                q.references,
                                [p::AssetReference {
                                    asset_id,
                                    asset_version: version
                                }]
                            );
                            answer(
                                reply,
                                p::GetStickerAssetsResponse {
                                    assets: vec![p::StickerView {
                                        id: asset_id,
                                        asset_version: version,
                                        owner_id: 22,
                                        kind: 1,
                                        file_id: 77,
                                        representation_revision: Some(7),
                                        ..Default::default()
                                    }],
                                },
                            );
                            Reference::StickerAsset(p::StickerAssetReference {
                                asset_id,
                                asset_version: version,
                            })
                        }
                        _ => unreachable!(),
                    };
                    peer.file(expected, true).await;
                }
            );
            assert!(result.is_err());
            assert!(peer.calls.try_recv().is_err());
        }
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn offline_observers_end_on_a_cache_wipe_from_an_independent_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let mut peer = Peer::new(Arc::new(open()), false).await;
    let external = open();
    let client = &peer.client;
    let transfers = client.subscribe_transfers(OWNER).await.unwrap();
    let sync = client.subscribe_sync_status(OWNER).await.unwrap();
    let incoming = client
        .subscribe_direct_message_recovery(OWNER)
        .await
        .unwrap();
    assert_eq!(transfers.next().await.unwrap(), Some(0));
    assert_eq!(
        sync.next().await.unwrap(),
        Some(crate::CloudSyncStatus::Unknown)
    );
    assert_eq!(incoming.next().await.unwrap(), Some(Default::default()));
    let reads = async { tokio::join!(transfers.next(), sync.next(), incoming.next()) };
    tokio::pin!(reads);
    assert!(timeout(Duration::from_millis(50), &mut reads)
        .await
        .is_err());
    external.clear_principal("user:42").unwrap();
    let (a, b, c) = timeout(BUDGET, reads).await.unwrap();
    assert!(a.unwrap().is_none() && b.unwrap().is_none() && c.unwrap().is_none());
    assert!(peer.calls.try_recv().is_err());
    client.close().await;
}

#[tokio::test]
async fn progress_survives_offline_reopen_and_only_explicit_abort_reaches_server() {
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let mut peer = Peer::new(open(), true).await;
        let watch = peer.client.subscribe_transfers(OWNER).await.unwrap();
        assert_eq!(watch.next().await.unwrap(), Some(0));
        let row = peer.started().await;
        assert_eq!(row.phase, TransferPhase::Uploading);
        assert_eq!(row.confirmed_bytes, 1);
        assert_eq!(row.total_bytes, 65537);
        assert!(row.can_abort);
        assert!(watch.next().await.unwrap().unwrap() > 0);
        watch.stop();
        assert_eq!(watch.next().await.unwrap(), None);
        assert!(peer.client.local_transfers(43).await.is_err());
        peer.client.close().await;
        drop((watch, peer));
        let mut peer = Peer::new(open(), false).await;
        assert_eq!(
            peer.client.local_transfers(OWNER).await.unwrap().transfers,
            std::slice::from_ref(&row)
        );
        peer.client.connect().await.unwrap();
        assert!(peer
            .client
            .abort_file_upload(OWNER, row.id.clone(), row.revision - 1)
            .await
            .is_err());
        assert!(peer.calls.try_recv().is_err());
        let client = peer.client.clone();
        let abort = client.abort_file_upload(OWNER, row.id.clone(), row.revision);
        let (result, ()) = tokio::join!(abort, async {
            let (q, reply) = peer
                .request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)
                .await;
            assert_eq!(q.upload_id, SESSION);
            answer(reply, p::AbortUploadResponse { aborted: true });
        });
        let result = result.unwrap();
        assert_eq!(result.phase, TransferPhase::Aborted);
        assert!(!result.can_abort);
        assert!(start(&client, CancelToken::new()).await.unwrap().is_err());
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_abort_before_handoff_releases_only_its_reservation() {
    timeout(BUDGET, async {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let mut peer = Peer::new(db.clone(), true).await;
        let row = peer.started().await;
        let client = &peer.client;
        let scope = TransferScope::capture(client).await.unwrap();
        let reserve = |revision| {
            AbortReservation::select(db.clone(), scope.clone(), row.id.clone(), Some(revision))
        };
        let (_, first) = reserve(row.revision).await.unwrap();
        let watch = client.subscribe_transfers(OWNER).await.unwrap();
        let pending = watch.next().await.unwrap().unwrap();
        drop(first);
        assert!(watch.next().await.unwrap().unwrap() > pending);
        let current = client
            .local_transfers(OWNER)
            .await
            .unwrap()
            .transfers
            .remove(0);
        assert!(current.can_abort);
        assert_eq!(current.confirmed_bytes, row.confirmed_bytes);
        assert!(reserve(row.revision).await.is_err());
        let (_, second) = reserve(current.revision).await.unwrap();
        db.release_upload_abort(
            &scope.principal,
            &scope.namespace,
            scope.incarnation,
            &row.id,
            row.revision,
        )
        .unwrap();
        assert_eq!(
            client.local_transfers(OWNER).await.unwrap().transfers[0].phase,
            TransferPhase::AbortUnconfirmed
        );
        drop(second);
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn refused_abort_requires_a_fresh_explicit_command_after_reopen() {
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let mut peer = Peer::new(open(), true).await;
        let row = peer.started().await;
        let client = peer.client.clone();
        let (result, ()) = tokio::join!(
            client.abort_file_upload(OWNER, row.id.clone(), row.revision),
            async {
                let (q, tx) = peer
                    .request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)
                    .await;
                assert_eq!(q.upload_id, SESSION);
                tx.send(Outcome::Error(RpcError {
                    code: 9,
                    message: "refused".into(),
                }))
                .unwrap();
            }
        );
        assert_eq!(
            result.unwrap_err().code(),
            crate::ErrorCode::FailedPrecondition
        );
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
        drop((client, peer));
        let mut peer = Peer::new(open(), true).await;
        let client = peer.client.clone();
        let current = client
            .local_transfers(OWNER)
            .await
            .unwrap()
            .transfers
            .remove(0);
        assert_eq!(current.id, row.id);
        assert!(current.can_abort && current.revision > row.revision);
        assert!(client
            .abort_file_upload(OWNER, row.id, row.revision)
            .await
            .is_err());
        assert!(peer.calls.try_recv().is_err());
        let (result, ()) = tokio::join!(
            client.abort_file_upload(OWNER, current.id, current.revision),
            async {
                let (q, tx) = peer
                    .request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)
                    .await;
                assert_eq!(q.upload_id, SESSION);
                answer(tx, p::AbortUploadResponse { aborted: true });
            }
        );
        assert_eq!(result.unwrap().phase, TransferPhase::Aborted);
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn abort_false_with_active_status_stays_fenced_until_terminal_status() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let row = peer.started().await;
        let client = peer.client.clone();
        let (result, ()) = tokio::join!(
            client.abort_file_upload(OWNER, row.id.clone(), row.revision),
            async {
                let (q, tx) = peer
                    .request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)
                    .await;
                assert_eq!(q.upload_id, SESSION);
                answer(tx, p::AbortUploadResponse { aborted: false });
                answer(peer.status(None).await, active());
            }
        );
        let pending = result.unwrap();
        assert_eq!(pending.phase, TransferPhase::AbortUnconfirmed);
        assert!(!pending.can_abort);
        assert!(client
            .abort_file_upload(OWNER, row.id.clone(), pending.revision)
            .await
            .is_err());

        let (result, ()) = tokio::join!(client.check_file_upload(OWNER, row.id), async {
            answer(
                peer.status(None).await,
                p::GetUploadStatusResponse {
                    status: UploadStatus::Expired as i32,
                    size_bytes: SOURCE.len() as i64,
                    ..Default::default()
                },
            );
        });
        let expired = result.unwrap();
        assert_eq!(expired.phase, TransferPhase::Expired);
        assert!(!expired.can_abort);
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn duplicate_upload_is_busy_across_connections_until_the_writer_stops() {
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let mut first = Peer::new(open(), true).await;
        let mut second = Peer::new(open(), true).await;
        let token = CancelToken::new();
        let writer = start(&first.client, token.clone());
        let (_, held) = first
            .request::<p::BeginUploadRequest>(rpc::BEGIN_UPLOAD)
            .await;
        for client in [&first.client, &second.client] {
            assert!(start(client, CancelToken::new()).await.unwrap().is_err());
        }
        assert!(first.calls.try_recv().is_err());
        assert!(second.calls.try_recv().is_err());
        token.cancel();
        assert!(writer.await.unwrap().is_err());
        drop(held);
        let row = second.started().await;
        assert_eq!(row.phase, TransferPhase::Uploading);
        first.client.close().await;
        second.client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ambiguous_abort_fences_a_held_empty_snapshot_and_explicit_resume() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let client = peer.client.clone();
        let writer = start(&client, CancelToken::new());
        peer.begin().await;
        let held = peer.status(None).await;
        let row = client
            .local_transfers(OWNER)
            .await
            .unwrap()
            .transfers
            .remove(0);
        let (result, ()) = tokio::join!(
            client.abort_file_upload(OWNER, row.id, row.revision),
            async {
                let (_, tx) = peer
                    .request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)
                    .await;
                tx.send(unavailable()).unwrap();
                answer(peer.status(None).await, active());
            }
        );
        assert_eq!(result.unwrap().phase, TransferPhase::AbortUnconfirmed);
        answer(
            held,
            p::GetUploadStatusResponse {
                received_ranges: Vec::new(),
                ..active()
            },
        );
        assert!(writer.await.unwrap().is_err());
        assert!(start(&client, CancelToken::new()).await.unwrap().is_err());
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_abort_is_reserved_before_dispatch_and_completion_can_win() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let row = peer.started().await;
        let client = peer.client.clone();
        {
            let abort = client.abort_file_upload(OWNER, row.id.clone(), row.revision);
            tokio::pin!(abort);
            let (q, _held) = tokio::select! {
                call=peer.request::<p::AbortUploadRequest>(rpc::ABORT_UPLOAD)=>call,
                _=&mut abort=>panic!("abort returned before dispatch"),
            };
            assert_eq!(q.upload_id, SESSION);
        }
        let pending = client
            .local_transfers(OWNER)
            .await
            .unwrap()
            .transfers
            .remove(0);
        assert_eq!(pending.phase, TransferPhase::AbortUnconfirmed);
        assert!(client
            .abort_file_upload(OWNER, row.id.clone(), pending.revision)
            .await
            .is_err());
        let (checked, ()) = tokio::join!(client.check_file_upload(OWNER, row.id), async {
            answer(
                peer.status(None).await,
                p::GetUploadStatusResponse {
                    status: 2,
                    size_bytes: 65537,
                    file: Some(complete()),
                    ..Default::default()
                },
            );
        });
        let result = checked.unwrap();
        assert_eq!(result.phase, TransferPhase::Complete);
        assert_eq!(result.confirmed_bytes, result.total_bytes);
        assert!(!result.can_abort);
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unknown_begin_part_and_completion_never_trigger_mutation_replay() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let first = start(&peer.client, CancelToken::new());
        let (_, tx) = peer
            .request::<p::BeginUploadRequest>(rpc::BEGIN_UPLOAD)
            .await;
        tx.send(unavailable()).unwrap();
        assert!(first.await.unwrap().unwrap_err().is_unknown_outcome());
        assert!(peer.calls.try_recv().is_err());

        let second = start(&peer.client, CancelToken::new());
        peer.begin().await;
        answer(peer.status(None).await, active());
        let (_, tx) = peer.request::<p::UploadPartRequest>(rpc::UPLOAD_PART).await;
        tx.send(unavailable()).unwrap();
        answer(peer.status(None).await, active());
        assert!(second.await.unwrap().unwrap_err().is_unknown_outcome());
        assert!(peer.calls.try_recv().is_err());

        let third = start(&peer.client, CancelToken::new());
        peer.begin().await;
        let mut all = active();
        all.received_ranges[0].start_index = 0;
        answer(peer.status(None).await, all.clone());
        let (_, tx) = peer
            .request::<p::CompleteUploadRequest>(rpc::COMPLETE_UPLOAD)
            .await;
        tx.send(unavailable()).unwrap();
        answer(peer.status(None).await, all);
        assert!(third.await.unwrap().unwrap_err().is_unknown_outcome());
        assert!(peer.calls.try_recv().is_err());
        peer.client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn completion_during_part_reconciliation_stops_the_writer() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let writer = start(&peer.client, CancelToken::new());
        peer.begin().await;
        answer(peer.status(None).await, active());
        let (_, tx) = peer.request::<p::UploadPartRequest>(rpc::UPLOAD_PART).await;
        tx.send(unavailable()).unwrap();
        answer(
            peer.status(None).await,
            p::GetUploadStatusResponse {
                status: UploadStatus::Completed as i32,
                size_bytes: SOURCE.len() as i64,
                file: Some(complete()),
                ..Default::default()
            },
        );
        assert_eq!(writer.await.unwrap().unwrap(), complete());
        assert_eq!(
            peer.client.local_transfers(OWNER).await.unwrap().transfers[0].phase,
            TransferPhase::Complete
        );
        assert!(peer.calls.try_recv().is_err());
        peer.client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unknown_completion_checks_original_snapshot_without_a_second_commit() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let result = start(&peer.client, CancelToken::new());
        peer.begin().await;
        answer(peer.status(None).await, active());
        let (q, tx) = peer.request::<p::UploadPartRequest>(rpc::UPLOAD_PART).await;
        assert_eq!(q.part_index, 0);
        answer(
            tx,
            p::UploadPartResponse {
                part_index: 0,
                already_present: false,
            },
        );
        let (q, tx) = peer
            .request::<p::CompleteUploadRequest>(rpc::COMPLETE_UPLOAD)
            .await;
        assert_eq!(q.upload_id, SESSION);
        assert_eq!(q.sha256.unwrap().as_ref(), crate::sha256(SOURCE));
        tx.send(unavailable()).unwrap();
        answer(
            peer.status(None).await,
            p::GetUploadStatusResponse {
                status: 2,
                size_bytes: 65537,
                file: Some(complete()),
                ..Default::default()
            },
        );
        assert_eq!(result.await.unwrap().unwrap(), complete());
        assert_eq!(
            peer.client.local_transfers(OWNER).await.unwrap().transfers[0].phase,
            TransferPhase::Complete
        );
        assert!(peer.calls.try_recv().is_err());
        peer.client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn contradictory_status_pages_never_suppress_a_part_or_advance_progress() {
    timeout(BUDGET, async {
        let mut peer = Peer::new(Arc::new(Storage::open_in_memory().unwrap()), true).await;
        let result = start(&peer.client, CancelToken::new());
        peer.begin().await;
        answer(
            peer.status(None).await,
            p::GetUploadStatusResponse {
                next_page_token: Some("next".into()),
                ..active()
            },
        );
        answer(
            peer.status(Some("next")).await,
            p::GetUploadStatusResponse {
                received_ranges: vec![],
                expires_at: Some(prost_types::Timestamp {
                    seconds: 2_000_000_001,
                    nanos: 0,
                }),
                ..active()
            },
        );
        assert!(result.await.unwrap().is_err());
        assert_eq!(
            peer.client.local_transfers(OWNER).await.unwrap().transfers[0].confirmed_bytes,
            0
        );
        assert!(peer.calls.try_recv().is_err());
        peer.client.close().await;
    })
    .await
    .unwrap();
}

mod viewer;
