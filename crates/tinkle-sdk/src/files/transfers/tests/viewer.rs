use super::*;
use crate::{files::MediaLease, publications::Kind};
use p::file_access_context::Reference;
use tinkle_sdk_schema::methods::{
    channelsservice, messagesservice, socialservice, stickersservice,
};

// Viewer and upload tests share fail-fast process-wide transfer admission.
static VIEWERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

async fn fixture(dir: &tempfile::TempDir) -> Peer {
    let db = Storage::open(dir.path().join("cache").to_str().unwrap()).unwrap();
    Peer::new(Arc::new(db), true).await
}

fn preview(peer: &Peer) -> std::path::PathBuf {
    let root = peer
        .client
        .sqlite_storage()
        .unwrap()
        .preparation_directory("user:42")
        .unwrap();
    let namespace = std::fs::read_dir(root.join("previews"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut files = std::fs::read_dir(namespace).unwrap();
    let file = files.next().unwrap().unwrap().path();
    assert!(files.next().is_none());
    file
}

async fn open_message(peer: &mut Peer) -> Arc<MediaLease> {
    let c = peer.client.clone();
    let (result, ()) = tokio::join!(
        Box::pin(c.open_media(OWNER, message_reference(), CancelToken::new())),
        peer.message()
    );
    result.unwrap()
}

fn message_context() -> Reference {
    Reference::Message(p::MessageFileReference {
        target: Some(crate::client::parse_target_key("target:room:7").unwrap()),
        message_id: 8,
    })
}

#[tokio::test]
async fn cancelled_preview_never_checkpoints_or_replaces_verified_metadata() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        for completed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut peer = fixture(&dir).await;
            let c = peer.client.clone();
            seed(&c.sqlite_storage().unwrap(), 1);
            if completed {
                open_message(&mut peer).await.stop();
            }
            let before = c.local_transfers(OWNER).await.unwrap();
            if completed {
                assert_eq!(before.transfers[0].phase, TransferPhase::Complete);
                assert!(!before.transfers[0].available);
            } else {
                assert!(before.transfers.is_empty());
            }
            let cancel = CancelToken::new();
            let (result, (held, path)) = tokio::join!(
                Box::pin(c.open_media(OWNER, message_reference(), cancel.clone())),
                async {
                    let context = Some(p::FileAccessContext {
                        reference: Some(message_context()),
                    });
                    answer(peer.file_request(context).await, file_info());
                    let (first, tx) = peer
                        .request::<p::DownloadPartRequest>(rpc::DOWNLOAD_PART)
                        .await;
                    assert_eq!(first.offset, 0);
                    answer(
                        tx,
                        p::DownloadPartResponse {
                            data: SOURCE[..65536].to_vec().into(),
                            offset: 0,
                            eof: false,
                        },
                    );
                    let (second, held) = peer
                        .request::<p::DownloadPartRequest>(rpc::DOWNLOAD_PART)
                        .await;
                    assert_eq!(second.offset, 65536);
                    let path = preview(&peer);
                    assert_eq!(c.trim_media_cache(OWNER, 0).await.unwrap(), 0);
                    assert!(path.exists());
                    let during = c.local_transfers(OWNER).await.unwrap();
                    assert_eq!(during.revision, before.revision);
                    assert_eq!(during.transfers, before.transfers);
                    cancel.cancel();
                    (held, path)
                }
            );
            assert!(result.is_err());
            assert!(!path.exists());
            drop(held);
            c.close().await;
            drop((c, peer));
            let reopened = fixture(&dir).await;
            let after = reopened.client.local_transfers(OWNER).await.unwrap();
            assert_eq!(after.revision, before.revision);
            assert_eq!(after.transfers, before.transfers);
            reopened.client.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn session_denial_interrupts_held_file_authorization_without_a_peer_reply() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let mut peer = fixture(&dir).await;
        let c = peer.client.clone();
        seed(&c.sqlite_storage().unwrap(), 1);
        let (result, (held, path)) = tokio::join!(
            Box::pin(c.open_media(OWNER, message_reference(), CancelToken::new())),
            async {
                let held = peer.hold_delivery(message_context()).await;
                let path = preview(&peer);
                c.session_state.denial(c.session_generation().unwrap());
                (held, path)
            }
        );
        assert!(result.is_err());
        assert!(!path.exists());
        let _ = held.send(Outcome::Payload(file_info().encode_to_vec()));
        assert!(peer.calls.try_recv().is_err());
        c.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn held_file_authorization_cannot_outlive_message_or_cache_replacement() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        for clear in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut peer = fixture(&dir).await;
            let c = peer.client.clone();
            let db = c.sqlite_storage().unwrap();
            seed(&db, 1);
            let (result, path) = tokio::join!(
                Box::pin(c.open_media(OWNER, message_reference(), CancelToken::new())),
                async {
                    let reply = peer.hold_delivery(message_context()).await;
                    let path = preview(&peer);
                    if clear {
                        db.clear_principal("user:42").unwrap();
                        seed(&db, 1);
                    } else {
                        seed(&db, 2);
                    }
                    answer(reply, file_info());
                    path
                }
            );
            assert!(result.is_err());
            assert!(!path.exists());
            assert!(peer.calls.try_recv().is_err());
            c.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_item_leases_are_not_interchangeable_and_expiry_purges_unclaimed_bytes() {
    let _permit = VIEWERS.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut peer = fixture(&dir).await;
    seed(&peer.client.sqlite_storage().unwrap(), 1);
    let first = timeout(BUDGET, open_message(&mut peer)).await.unwrap();
    let path = preview(&peer);
    let second = timeout(BUDGET, open_message(&mut peer)).await.unwrap();
    assert_ne!(first.uri(), second.uri());
    assert!(first.claim(second.uri()).await.is_err());
    assert!(first.wait_for_invalidation().await.is_err());
    let other = second.claim(second.uri()).await.unwrap();
    assert_ne!(path, other);
    let mut waiter = Box::pin(second.wait_for_invalidation());
    assert!(futures_util::poll!(&mut waiter).is_pending());
    drop(waiter);
    assert!(!other.exists());
    assert!(!second.is_current());
    assert!(path.exists());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(!first.is_current());
    assert!(first.claim(first.uri()).await.is_err());
    tokio::time::resume();
    timeout(BUDGET, async {
        while path.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(peer.calls.try_recv().is_err());
    peer.client.close().await;
}

#[test]
fn runtime_shutdown_releases_an_unclaimed_preview_even_with_retained_handles() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _permit = runtime.block_on(VIEWERS.acquire()).unwrap();
    let (peer, lease) = runtime.block_on(async {
        let mut peer = fixture(&dir).await;
        seed(&peer.client.sqlite_storage().unwrap(), 1);
        let lease = timeout(BUDGET, open_message(&mut peer)).await.unwrap();
        (peer, lease)
    });
    let path = preview(&peer);
    assert!(lease.is_current());
    runtime.shutdown_timeout(BUDGET);
    assert!(!lease.is_current());
    assert!(!path.exists());
    drop(peer);
}

#[tokio::test]
async fn reconnect_fences_the_old_runtime_and_its_unclaimed_uri() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let mut peer = fixture(&dir).await;
        let c = peer.client.clone();
        seed(&c.sqlite_storage().unwrap(), 1);
        let old = c.for_session_generation(c.session_generation().unwrap());
        let lease = open_message(&mut peer).await;
        let path = preview(&peer);
        c.reconnect().await.unwrap();
        while path.exists() {
            tokio::task::yield_now().await;
        }
        assert!(!lease.is_current());
        assert!(lease.claim(lease.uri()).await.is_err());
        for (client, owner) in [(&old, OWNER), (&c, OWNER + 1)] {
            assert!(client
                .open_media(owner, message_reference(), CancelToken::new())
                .await
                .is_err());
        }
        assert!(peer.calls.try_recv().is_err());
        let fresh = open_message(&mut peer).await;
        assert!(fresh.claim(lease.uri()).await.is_err());
        let path = fresh.claim(fresh.uri()).await.unwrap();
        let mut wait = Box::pin(fresh.wait_for_invalidation());
        assert!(futures_util::poll!(&mut wait).is_pending());
        c.set_principal_user_id(43).await;
        wait.await.unwrap();
        assert!(!path.exists());
        c.close().await;
    })
    .await
    .unwrap();
}

const POST: MediaReference = MediaReference::Post {
    post_id: 12,
    file_id: 77,
};

async fn post(peer: &mut Peer) {
    let (q, reply) = peer
        .request::<p::GetPostRequest>(socialservice::GET_POST)
        .await;
    assert_eq!(q.post_id, 12);
    answer(
        reply,
        p::GetPostResponse {
            post: Some(p::Post {
                post_id: 12,
                revision: 1,
                author_id: 7,
                published_at: Some(prost_types::Timestamp {
                    seconds: 1700000000,
                    nanos: 0,
                }),
                media: vec![p::SocialMedia {
                    file_id: 77,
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
                }],
                ..Default::default()
            }),
        },
    );
}

#[tokio::test]
async fn post_withdrawal_interrupts_held_authorization_and_purges_before_or_during_playback() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let mut peer = fixture(&dir).await;
        let c = peer.client.clone();
        let caller = c.for_session_generation(c.session_generation().unwrap());
        let open = || Box::pin(c.open_media(OWNER, POST, CancelToken::new()));
        let (result, (held, path)) = tokio::join!(open(), async {
            post(&mut peer).await;
            let held = peer.hold_delivery(Reference::PostId(12)).await;
            let path = preview(&peer);
            caller.stop_publication_viewer(Kind::Post, 12).await;
            (held, path)
        });
        assert!(result.is_err());
        assert!(!path.exists());
        let _ = held.send(Outcome::Payload(file_info().encode_to_vec()));
        for playing in [false, true] {
            let (opened, ()) = tokio::join!(open(), async {
                post(&mut peer).await;
                peer.file(Reference::PostId(12), false).await;
            });
            let lease = opened.unwrap();
            assert!(lease.video());
            let path = preview(&peer);
            if playing {
                assert_eq!(lease.claim(lease.uri()).await.unwrap(), path);
                let mut wait = Box::pin(lease.wait_for_invalidation());
                assert!(futures_util::poll!(&mut wait).is_pending());
                caller.stop_publication_viewer(Kind::Post, 12).await;
                wait.await.unwrap();
            } else {
                caller.stop_publication_viewer(Kind::Post, 12).await;
                while path.exists() {
                    tokio::task::yield_now().await;
                }
            }
            assert!(!lease.is_current());
            assert!(!path.exists());
            assert!(lease.claim(lease.uri()).await.is_err());
        }
        assert!(peer.calls.try_recv().is_err());
        c.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn post_withdrawal_purges_playback_after_claim_deadline_with_a_parked_waiter() {
    let _permit = VIEWERS.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut peer = fixture(&dir).await;
    // Advance only the renderer clock. The encrypted socket and its liveness
    // owner must keep running on real time throughout the withdrawal.
    let renderer = async move {
        let client = peer.client.clone();
        let generation = client.session_generation().unwrap();
        let caller = client.for_session_generation(generation.clone());
        let lease = timeout(BUDGET, async {
            let (opened, ()) =
                tokio::join!(client.open_media(OWNER, POST, CancelToken::new()), async {
                    post(&mut peer).await;
                    peer.file(Reference::PostId(12), false).await;
                });
            opened.unwrap()
        })
        .await
        .unwrap();
        let path = lease.claim(lease.uri()).await.unwrap();
        let mut wait = Box::pin(lease.wait_for_invalidation());
        assert!(futures_util::poll!(&mut wait).is_pending());
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        assert!(!generation.closed.is_cancelled());
        assert!(lease.is_current() && path.exists());
        caller.stop_publication_viewer(Kind::Post, 12).await;
        // Do not poll the renderer waiter until the private copy is already gone.
        timeout(BUDGET, async {
            while path.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!lease.is_current());
        timeout(BUDGET, wait).await.unwrap().unwrap();
        assert!(!generation.closed.is_cancelled());
        assert!(peer.calls.try_recv().is_err());
        client.close().await;
    };
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(renderer)
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sticker_withdrawal_interrupts_the_held_read_without_a_file_or_a_second_lookup() {
    let _permit = VIEWERS.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut peer = fixture(&dir).await;
    let c = peer.client.clone();
    let reference = MediaReference::Sticker {
        asset_id: 88,
        version: u64::MAX,
    };
    let mut open = Box::pin(c.open_media(OWNER, reference, CancelToken::new()));
    let (query, held) = tokio::select! {
        result = &mut open => panic!("early viewer result: {}", result.is_ok()),
        request = peer.request::<p::GetStickerAssetsRequest>(stickersservice::GET_STICKER_ASSETS) => request,
    };
    assert!(query.asset_ids.is_empty() && query.message_reference.is_none());
    assert_eq!(
        query.references,
        [p::AssetReference {
            asset_id: 88,
            asset_version: u64::MAX
        }]
    );
    c.session_generation().unwrap().profile_hint(&[p::Update {
        change: Some(p::update::Change::StickerAssetChanged(
            p::StickerAssetChanged {
                asset_id: 88,
                asset_version: Some(u64::MAX),
            },
        )),
    }]);
    assert!(timeout(Duration::from_secs(1), open)
        .await
        .unwrap()
        .is_err());
    drop(held);
    assert!(peer.calls.try_recv().is_err());
    c.close().await;
}

#[tokio::test]
async fn images_bind_exact_identity_version_and_preserve_frozen_representations() {
    let _permit = VIEWERS.acquire().await.unwrap();
    timeout(BUDGET, async {
        let dir = tempfile::tempdir().unwrap();
        let mut peer = fixture(&dir).await;
        let c = peer.client.clone();
        for request in [
            MediaReference::ProfilePhoto {
                user_id: 10,
                photo_id: 11,
            },
            MediaReference::RoomPhoto {
                room_id: 7,
                photo_id: 11,
            },
            MediaReference::RoomPhoto {
                room_id: 8,
                photo_id: 11,
            },
            MediaReference::Sticker {
                asset_id: 88,
                version: u64::MAX,
            },
        ] {
            for (wrong, revision, replaced) in [
                (true, Some(7), false),
                (false, None, false),
                (false, Some(0), false),
                (false, Some(7), true),
                (false, Some(u64::MAX), false),
            ] {
                let valid = !wrong && revision != Some(0);
                let (opened, ()) = tokio::join!(
                    Box::pin(c.open_media(OWNER, request, CancelToken::new())),
                    async {
                        let photo_id = if wrong { 12 } else { 11 };
                        let context = match request {
                            MediaReference::ProfilePhoto { user_id, .. } => {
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
                                            representation_revision: revision,
                                            ..Default::default()
                                        }],
                                        selected_photo_id: Some(photo_id),
                                        gallery_revision: None,
                                    },
                                );
                                Reference::ProfilePhoto(p::ProfilePhotoReference {
                                    user_id,
                                    photo_id,
                                })
                            }
                            MediaReference::RoomPhoto { room_id, .. } => {
                                let (q, reply) = peer
                                    .request::<p::GetChannelsRequest>(channelsservice::GET_CHANNELS)
                                    .await;
                                assert_eq!(q.channel_ids, [room_id]);
                                let group = room_id == 8;
                                let chats = vec![p::Chat {
                                    chat_id: room_id,
                                    chat_type: if group { p::ChatType::Group as i32 } else { 2 },
                                    photo: Some(p::ChatPhoto {
                                        photo_id,
                                        file_id: 77,
                                        representation_revision: revision,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                }];
                                if group {
                                    answer(reply, p::GetChannelsResponse::default());
                                    let (q, reply) = peer
                                        .request::<p::GetChatsRequest>(messagesservice::GET_CHATS)
                                        .await;
                                    assert_eq!(q.chat_ids, [room_id]);
                                    answer(reply, p::GetChatsResponse { chats });
                                } else {
                                    answer(reply, p::GetChannelsResponse { chats });
                                }
                                Reference::ChatPhoto(p::ChatPhotoReference {
                                    chat_id: room_id,
                                    photo_id,
                                })
                            }
                            MediaReference::Sticker { asset_id, version } => {
                                let (q, reply) = peer
                                    .request::<p::GetStickerAssetsRequest>(
                                        stickersservice::GET_STICKER_ASSETS,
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
                                            asset_version: if wrong {
                                                version - 1
                                            } else {
                                                version
                                            },
                                            owner_id: 22,
                                            kind: 1,
                                            file_id: 77,
                                            representation_revision: revision,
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
                        if replaced {
                            let reply = peer.hold_delivery(context).await;
                            let generation = c.session_generation().unwrap();
                            match request {
                                MediaReference::ProfilePhoto { .. } => {
                                    generation.account_updates.all()
                                }
                                MediaReference::RoomPhoto { .. } => {
                                    c.live_mgr().await.unwrap().mark_action_hint()
                                }
                                MediaReference::Sticker { .. } => {
                                    generation
                                        .sticker_catalog
                                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                }
                                _ => unreachable!(),
                            }
                            answer(reply, file_info());
                        } else if valid {
                            peer.file(context, false).await;
                        }
                    }
                );
                if valid && !replaced {
                    let lease = opened.unwrap();
                    let path = lease.claim(lease.uri()).await.unwrap();
                    assert_eq!(std::fs::read(&path).unwrap(), SOURCE);
                    if let MediaReference::Sticker { asset_id, version } = request {
                        let mut waiter = Box::pin(lease.wait_for_invalidation());
                        assert!(futures_util::poll!(&mut waiter).is_pending());
                        let change = p::StickerAssetRepresentationChanged {
                            asset: Some(p::AssetReference {
                                asset_id,
                                asset_version: version,
                            }),
                            main_file_id: 77,
                            representation_revision: u64::MAX,
                        };
                        c.session_generation().unwrap().profile_hint(&[p::Update {
                            change: Some(p::update::Change::StickerAssetRepresentationChanged(
                                change,
                            )),
                        }]);
                        assert!(!lease.is_current());
                        waiter.await.unwrap();
                        assert!(!path.exists());
                    } else if revision.is_none() {
                        let mut waiter = Box::pin(lease.wait_for_invalidation());
                        assert!(timeout(Duration::from_millis(20), &mut waiter)
                            .await
                            .is_err());
                        match request {
                            MediaReference::ProfilePhoto { user_id, .. } => {
                                let change = p::UserChanged { user_id };
                                c.session_generation().unwrap().account_updates.hints(&[
                                    p::Update {
                                        change: Some(p::update::Change::UserChanged(change)),
                                    },
                                ]);
                            }
                            MediaReference::RoomPhoto { .. } => {
                                c.live_mgr().await.unwrap().mark_action_hint();
                            }
                            _ => unreachable!(),
                        }
                        waiter.await.unwrap();
                        assert!(!lease.is_current() && !path.exists());
                    } else {
                        lease.stop();
                    }
                    let transfers = c.local_transfers(OWNER).await.unwrap();
                    assert_eq!(transfers.transfers[0].representation_revision, revision);
                    assert!(!transfers.transfers[0].available);
                } else {
                    assert!(opened.is_err());
                }
                assert!(peer.calls.try_recv().is_err());
            }
        }
        c.close().await;
    })
    .await
    .unwrap();
}
