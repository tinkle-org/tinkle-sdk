//! Protected Returning owner, ordinary foreground pass, no recipient hints.
use super::*;
use crate::session_review_tests::support;
use syntra_core::{
    proto::{frame, Frame, RpcResult},
    secure_channel,
};
use tinkle_sdk_schema::methods::{accountservice, messagesservice};
use tokio::sync::{mpsc, oneshot};

type Replies = mpsc::Receiver<(Vec<u8>, oneshot::Sender<Outcome>)>;

#[path = "foreground/frozen.rs"]
mod frozen;

fn view(id: i64, version: u64) -> p::StickerView {
    p::StickerView {
        representation_revision: Some(1),
        ..super::view(id, version)
    }
}

fn draft() -> p::StickerPackDetail {
    let mut v = detail();
    v.is_installed = false;
    v.published = false;
    v.owner_id = 42;
    for item in &mut v.stickers {
        item.owner_id = 42;
        item.representation_revision = Some(1);
    }
    v
}

fn previous(v: &mut p::StickerView) {
    v.representation_revision = Some(2);
    v.thumbnail = Some(p::Thumbnail {
        file_id: 90 + v.file_id,
        width: 8,
        height: 8,
    });
}

fn retained() -> Vec<p::StickerView> {
    let mut assets = draft().stickers;
    assets.extend([view(5, 1), view(5, u64::MAX), view(7, 1)]);
    assets.sort_by_key(|v| (v.id, v.asset_version));
    assets
}

async fn exact_batch(rx: &mut Replies) -> oneshot::Sender<Outcome> {
    let (wire, reply) = timeout(PAGE_TIME, rx.recv()).await.unwrap().unwrap();
    let request = p::GetStickerAssetsRequest {
        references: retained()
            .into_iter()
            .map(|v| p::AssetReference {
                asset_id: v.id,
                asset_version: v.asset_version,
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(wire, request.encode_to_vec());
    reply
}

async fn protected(
    db: Arc<Storage>,
    reset: bool,
) -> (Client, syntra_net::tcp::HostHandle, Replies) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = own_dialog_tests::client(support::config(listener.local_addr().unwrap()), db, 8);
    client.set_principal_user_id(42).await;
    let (store, status) =
        crate::enrollment::review_tests::fixture_store(&client, 4_102_444_800).await;
    client.bind_enrollment_store(store.clone()).await.unwrap();
    client
        .retirement
        .bind(support::trust(), &status, store, false, false);
    client.arm_retirement_schedule().await;
    let (tx, replies) = mpsc::channel(1);
    let mut security = support::server_security();
    security.mode = secure_channel::Mode::Returning;
    security.store = Some(Arc::new(own_dialog_tests::Keys));
    let server = async {
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let outcome = match r.method.as_str() {
                    accountservice::GET_SESSIONS => payload(p::GetSessionsResponse {
                        sessions: vec![p::Session {
                            id: "12345678-1234-4234-8234-123456789abc".into(),
                            current: true,
                            active_date: 1,
                            ..Default::default()
                        }],
                    }),
                    messagesservice::GET_DIALOGS => Outcome::Payload(vec![]),
                    rpc::GET_FAVORITE_STICKERS if r.payload.is_empty() => {
                        let mut item = view(7, 1);
                        if reset {
                            previous(&mut item);
                        }
                        payload(p::GetFavoriteStickersResponse {
                            stickers: vec![item],
                        })
                    }
                    rpc::GET_PACK => {
                        assert_eq!(r.payload, p::GetPackRequest { pack_id: 9 }.encode_to_vec());
                        let mut pack = draft();
                        if reset {
                            pack.stickers.iter_mut().for_each(previous);
                        }
                        payload(p::GetPackResponse { pack: Some(pack) })
                    }
                    rpc::GET_STICKER_ASSETS => {
                        let (reply, wait) = oneshot::channel();
                        tx.send((r.payload, reply)).await.unwrap();
                        wait.await.unwrap_or(Outcome::Payload(vec![]))
                    }
                    method => Outcome::Payload(
                        empty_foreground_reply(method, &r.payload)
                            .unwrap_or_else(|| panic!("unexpected foreground method {method}")),
                    ),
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
    let (result, host) = tokio::join!(client.connect(), server);
    result.unwrap();
    let startup = client.subscribe_session_state().await.unwrap();
    crate::session_review_tests::review(&startup).await;
    startup.stop();
    (client, host, replies)
}

async fn seed(reader: &Client, db: &Storage) -> Pass {
    let pass = Pass {
        id: 94,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(db).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    let account = reader.local_collection_account(42).unwrap().unwrap();
    let mut views = pos.foreground_stickers(db, account).unwrap();
    views.installed = Some(vec![]);
    views.recent = Some(vec![]);
    views.favorite = Some(vec![view(7, 1)]);
    views.packs.push((9, Some(draft())));
    for version in [1, u64::MAX] {
        views
            .assets
            .push((5, Some(version), Some(view(5, version))));
    }
    pos.commit_foreground_stickers(db, &views, || true).unwrap();
    pass
}

#[tokio::test]
async fn protected_foreground_reopens_exact_only_draft_and_favorite_without_hints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("foreground");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    for reset in [false, true] {
        {
            let db = open();
            let (client, host, _) = protected(db.clone(), reset).await;
            let reader = client.own_dialog_scope(42).await.unwrap();
            if !reset {
                seed(&reader, &db).await;
            } else {
                let pass = Pass {
                    id: 95,
                    principal: USER.into(),
                    incarnation: db.principal_cache_incarnation(USER).unwrap(),
                };
                pass.begin(&db).unwrap();
                for change in [Transition::Cut(b"cut"), Transition::Scanned] {
                    reader
                        .position(&pass)
                        .await
                        .unwrap()
                        .commit(&db, change, || true)
                        .unwrap();
                }
                // Consume one cut obligation before reset. Reset must retain
                // that live pin as well as the other still-unread selectors.
                let pos = reader.position(&pass).await.unwrap();
                let account = reader.local_collection_account(42).unwrap().unwrap();
                let mut views = pos.foreground_stickers(&db, account).unwrap();
                let mut pin = view(5, u64::MAX);
                previous(&mut pin);
                views.assets.push((5, Some(u64::MAX), Some(pin)));
                pos.commit_foreground_stickers(&db, &views, || true)
                    .unwrap();
                reader
                    .position(&pass)
                    .await
                    .unwrap()
                    .commit(&db, Transition::Reset(b"reset"), || true)
                    .unwrap();
                let sql = Connection::open(&path).unwrap();
                assert_eq!(count(&sql, "sticker_items_v1"), 0);
                assert_eq!(count(&sql, "sticker_media_v1"), 0);
                assert_eq!(count(&sql, "sticker_recheck_v1"), 6);
            }
            client.close().await;
            host.close().await;
        }
        let db = open();
        let (client, host, mut rx) = protected(db.clone(), reset).await;
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(Mode::Scan).0;
        let mgr = reader.live_mgr().await.unwrap();
        let revisions = (
            mgr.cloud_hints.load(Ordering::SeqCst),
            reader.session_generation().unwrap().dialogs.revision(),
        );
        let mut status = mgr.cloud_status.subscribe();
        let sql = Connection::open(&path).unwrap();
        let serve = async {
            let reply = exact_batch(&mut rx).await;
            assert_ne!(status.borrow().status, Status::CaughtUp);
            assert_eq!(
                count(&sql, "sticker_packs_v1 WHERE published=0 AND detail=1"),
                1
            );
            assert_eq!(items_without_position(&sql, "favorite"), 1);
            if reset {
                assert_eq!(items_without_position(&sql, "exact"), 0);
                assert!(client
                    .local_sticker_library()
                    .await
                    .unwrap()
                    .favorites
                    .is_none());
            }
            let mut assets = retained();
            for v in &mut assets {
                if reset {
                    v.representation_revision = Some(3);
                } else {
                    previous(v);
                }
            }
            if reset {
                assets.retain(|v| !(v.id == 5 && v.asset_version == 1));
            }
            reply
                .send(payload(p::GetStickerAssetsResponse { assets }))
                .unwrap();
            let ready = status
                .wait_for(|v| v.status == Status::CaughtUp)
                .await
                .unwrap();
            assert_eq!(ready.status, Status::CaughtUp);
        };
        timeout(PAGE_TIME, async {
            tokio::select! {
                result = reader.cloud_pass(&mgr, USER.into(), revisions) => panic!("premature exit {result:?}"),
                _ = serve => {}
            }
        }).await.unwrap();
        assert_eq!(count(&sql, "sticker_recheck_v1"), 0);
        if reset {
            assert_eq!(
                count(
                    &sql,
                    "recipient_updates_v1 WHERE pending=1 AND checkpoint=X'7265736574'"
                ),
                1
            );
            assert_eq!(
                count(
                    &sql,
                    "sticker_media_v1 WHERE revision=X'0000000000000003' AND thumb IS NULL"
                ),
                4
            );
            assert_eq!(items_without_position(&sql, "exact"), 4);
        } else {
            assert_eq!(count(&sql, "recipient_updates_v1"), 0);
            assert_eq!(count(&sql, "sticker_media_v1 WHERE thumb IS NOT NULL"), 5);
        }
        for table in ["files", "entity_files", "message_files"] {
            assert_eq!(count(&sql, table), 0);
        }
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn yielding_a_catalog_page_cannot_park_the_shared_checkpoint_writer() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, mut requests) = protected(db.clone(), false).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = seed(&reader, &db).await;
    let held = reader.checkpoint_save.lock().await;
    let mut page = Box::pin(reader.catalog_turn(&pass, StickerSweep::new(false)));
    assert!(timeout(Duration::from_millis(25), &mut page).await.is_err());
    drop(held);
    // The next supervisor turn must be able to acquire the FIFO writer
    // without first polling the catalog waiter again.
    timeout(PAGE_TIME, reader.cloud_db(|_| Ok(())))
        .await
        .expect("catalog held the checkpoint queue")
        .unwrap();
    assert_eq!(page.await.unwrap().1, Status::CatchingUp);
    assert!(requests.try_recv().is_err());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn incremental_exact_batches_resume_inside_one_asset_across_unsigned_versions() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, host, mut rx) = protected(db.clone(), false).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: 123,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    let account = reader.local_collection_account(42).unwrap().unwrap();
    let mut views = pos.foreground_stickers(&db, account).unwrap();
    views.installed = Some(vec![]);
    views.recent = Some(vec![]);
    views.favorite = Some(vec![]);
    let versions: Vec<_> = (1..=15).chain([1 << 63, u64::MAX]).collect();
    for &version in versions.iter().rev() {
        views
            .assets
            .push((5, Some(version), Some(view(5, version))));
    }
    pos.commit_foreground_stickers(&db, &views, || true)
        .unwrap();
    let mut sweep = StickerSweep::new(true);
    for _ in 0..2 {
        assert_eq!(
            sweep.turn(&reader, &pass).await.unwrap(),
            Status::CatchingUp
        );
    }
    for batch in versions.chunks(15) {
        let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let (wire, reply) = timeout(PAGE_TIME, rx.recv()).await.unwrap().unwrap();
            let request = p::GetStickerAssetsRequest {
                references: batch
                    .iter()
                    .map(|&asset_version| p::AssetReference {
                        asset_id: 5,
                        asset_version,
                    })
                    .collect(),
                ..Default::default()
            };
            assert_eq!(wire, request.encode_to_vec());
            reply
                .send(payload(p::GetStickerAssetsResponse {
                    assets: batch.iter().map(|&v| view(5, v)).collect(),
                }))
                .unwrap();
        });
        assert_eq!(result.unwrap(), Status::CatchingUp);
    }
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
    assert!(rx.is_empty());
    client.close().await;
    host.close().await;
}

fn items_without_position(sql: &Connection, lane: &str) -> i64 {
    sql.query_row(
        "SELECT count(*) FROM sticker_items_v1 WHERE lane=?",
        [lane],
        |r| r.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn held_exact_batch_rejects_supersession_bad_tail_and_terminal_denial() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut rx) = protected(db.clone(), false).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = seed(&reader, &db).await;
    let sql = Connection::open(path).unwrap();
    for case in ["hint", "catalog", "malformed", "denied"] {
        let mut sweep = StickerSweep::new(false);
        for _ in 0..4 {
            assert_eq!(
                sweep.turn(&reader, &pass).await.unwrap(),
                Status::CatchingUp
            );
        }
        let manager = reader.live_mgr().await.unwrap();
        let (result, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let reply = exact_batch(&mut rx).await;
            let mut assets = retained();
            assets.iter_mut().for_each(previous);
            match case {
                "hint" => manager.mark_action_hint(),
                "catalog" => {
                    reader
                        .session_generation()
                        .unwrap()
                        .sticker_catalog
                        .fetch_add(1, Ordering::SeqCst);
                }
                "malformed" => assets.last_mut().unwrap().file_id += 1,
                _ => {
                    deny(reply);
                    return;
                }
            }
            reply
                .send(payload(p::GetStickerAssetsResponse { assets }))
                .unwrap();
        });
        if case == "denied" {
            assert!(result.is_err() && client.session_state.denied());
            assert_eq!(count(&sql, "sticker_lists_v1"), 0);
            assert_eq!(count(&sql, "sticker_recheck_v1"), 0);
        } else {
            assert_eq!(result.unwrap(), Status::Failed);
            assert_eq!(items_without_position(&sql, "exact"), 2);
        }
        assert_eq!(count(&sql, "sticker_media_v1 WHERE thumb IS NOT NULL"), 0);
        assert_eq!(count(&sql, "recipient_updates_v1"), 0);
    }
    client.close().await;
    host.close().await;
}
