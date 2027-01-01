//! Actor-private asset changes never follow the current pack head.
use super::*;

fn request() -> p::UpdateStickerAssetRequest {
    p::UpdateStickerAssetRequest {
        request_id: UUID.into(),
        asset_id: 31,
        fallback_text: Some("new".into()),
        expected_version: 5,
        ..Default::default()
    }
}

fn hints() -> Vec<p::Update> {
    [2, 3, 1]
        .map(|revision| {
            update(Change::AssetChangeChanged(p::AssetChangeChanged {
                request_id: UUID.into(),
                asset_id: Some(31),
                revision,
            }))
        })
        .into()
}

async fn lookup(server: &mut Gateway) -> tokio::sync::oneshot::Sender<Outcome> {
    server
        .request(
            s::GET_ASSET_CHANGE,
            p::GetAssetChangeRequest {
                request_id: UUID.into(),
                asset_id: Some(31),
            },
        )
        .await
}

fn accepted(version: Option<u64>, owner: Option<i64>) -> Outcome {
    Outcome::Payload(
        p::GetAssetChangeResponse {
            asset_change: Some(p::AssetChange {
                request_id: UUID.into(),
                asset_id: Some(31),
                revision: 3,
                state: 3,
                accepted: version.map(|asset_version| p::AssetReference {
                    asset_id: 31,
                    asset_version,
                }),
                reference_withheld: Some(version.is_none()),
                retain_until: deadline(),
                ..Default::default()
            }),
            asset: owner.map(|owner_id| p::StickerView {
                id: 31,
                owner_id,
                asset_version: 6,
                file_id: 9,
                kind: 2,
                fallback_text: "new".into(),
                representation_revision: Some(1),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
    )
}

#[tokio::test]
async fn metadata_noop_preserves_version_and_ignores_an_unrelated_legacy_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("asset");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(path).unwrap();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "current", SELF, s::UPDATE_STICKER_ASSET, request());
    let original = read(&db, "current");
    let other = p::UpdateStickerAssetRequest {
        request_id: OTHER.into(),
        ..request()
    };
    sql.execute(
        "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state,revision)
         VALUES(?1,?2,'legacy',?3,?4,?5,?6,1)",
        (USER,&original.source,SELF,s::UPDATE_STICKER_ASSET,other.encode_to_vec().repeat(2),S::ActionUnconfirmed as i64),
    ).unwrap();
    let (step, ()) = exchange(&reader, &pass, true, "metadata noop", async {
        server.page(b"cut", b"next", hints()).await;
        lookup(&mut server)
            .await
            .send(accepted(Some(5), None))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(read(&db, "legacy").state, S::ActionUnconfirmed);
    let saved = read(&db, "current");
    assert_eq!(saved.state, S::ActionSucceeded);
    assert_eq!(saved.payload, original.payload);
    assert_eq!(
        p::UpdateStickerAssetResponse::decode(saved.response.as_slice())
            .unwrap()
            .asset_change
            .unwrap()
            .accepted
            .unwrap()
            .asset_version,
        5
    );
    server.close(client).await;
}

#[tokio::test]
async fn asset_lookup_checks_optional_disclosure_and_preserves_withheld_identity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("asset");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "job", SELF, s::UPDATE_STICKER_ASSET, request());
    let prior = read(&db, "job");
    for bad in [
        accepted(Some(6), Some(43)),
        accepted(Some(7), Some(42)),
        accepted(None, Some(42)),
        accepted(Some(4), None),
    ] {
        let (step, ()) = exchange(&reader, &pass, true, "foreign asset", async {
            server.page(b"cut", b"bad", hints()).await;
            lookup(&mut server).await.send(bad).unwrap();
        })
        .await;
        assert!(matches!(step, Err(TinkleError::Codec(_))));
        assert_eq!(read(&db, "job"), prior);
    }
    let updates = client.subscribe_chat_revisions(42).await.unwrap();
    let before = updates.next().await.unwrap().unwrap().revision;
    for (after, next, payload) in [
        (
            b"cut".as_slice(),
            b"original".as_slice(),
            accepted(Some(6), Some(42)),
        ),
        (b"original", b"next", accepted(None, None)),
    ] {
        let (step, ()) = exchange(&reader, &pass, true, "commit asset", async {
            server.page(after, next, hints()).await;
            lookup(&mut server).await.send(payload).unwrap();
        })
        .await;
        assert!(matches!(step, Ok(Step::Done)));
        let receipt =
            p::UpdateStickerAssetResponse::decode(read(&db, "job").response.as_slice()).unwrap();
        assert!(receipt.asset.is_none());
        assert_eq!(
            receipt.asset_change.unwrap().accepted.is_none(),
            next == b"next"
        );
        assert_eq!(db.file_refcount(USER, "", 9).unwrap(), 0);
        let position = reader.position(&pass).await.unwrap();
        for selector in [None, Some(6)] {
            assert!(position.sticker_asset(&db, 31, selector).unwrap().is_none());
        }
    }
    assert!(
        timeout(PAGE_TIME, updates.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision
            > before
    );
    updates.stop();
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    reader.finish_recipient_scan(pos).await.unwrap();
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let prior = read(&db, "job");
    let (step, ()) = exchange(&reader, &pass, true, "changed accepted version", async {
        server.page(b"reset", b"later", hints()).await;
        lookup(&mut server)
            .await
            .send(accepted(Some(7), None))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = exchange(&reader, &pass, true, "asset denial", async {
        server.page(b"reset", b"later", hints()).await;
        deny(lookup(&mut server).await);
    })
    .await;
    assert!(matches!(step, Err(e) if e.code() == crate::ErrorCode::PermissionDenied));
    assert_eq!(read(&db, "job"), prior);
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn asset_update_and_create_share_one_actor_key_even_for_an_undispatched_competitor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("asset");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(path).unwrap();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "original", SELF, s::UPDATE_STICKER_ASSET, request());
    let original = read(&db, "original");
    let (result, ()) = exchange(&reader, &pass, true, "legacy competing create", async {
        server.page(b"cut", b"next", hints()).await;
        let held = lookup(&mut server).await;
        let create = p::CreateStickerAssetRequest {
            request_id: UUID.into(),
            kind: 1,
            source: Some(p::StickerAssetSource {
                file_id: 9,
                metadata: Some(p::StickerMetadata {
                    width: 2,
                    height: 2,
                    format: 4,
                    validation: Some(p::MediaValidation {
                        profile: 1,
                        version: 1,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        sql.execute(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
             VALUES(?1,?2,'other',?3,?4,?5,?6)",
            (
                USER,
                &original.source,
                SELF,
                s::CREATE_STICKER_ASSET,
                create.encode_to_vec(),
                S::ActionPrepared as i64,
            ),
        )
        .unwrap();
        held.send(accepted(Some(6), None)).unwrap();
    })
    .await;
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    let (result, ()) = exchange(
        &reader,
        &pass,
        true,
        "ambiguous selector",
        server.page(b"cut", b"next", hints()),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, "original"), original);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn asset_unchanged_receipt_cannot_survive_disposal_during_a_duplicate_lookup() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, "job", SELF, s::UPDATE_STICKER_ASSET, request());
    let (step, ()) = exchange(&reader, &pass, true, "terminal asset", async {
        server.page(b"cut", b"next", hints()).await;
        lookup(&mut server)
            .await
            .send(accepted(Some(6), None))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    let (step, ()) = exchange(&reader, &pass, true, "held asset", async {
        server.page(b"next", b"later", hints()).await;
        let held = lookup(&mut server).await;
        assert!(client.sending().discard("job".into()).await.unwrap());
        held.send(accepted(Some(6), None)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    server.close(client).await;
}
