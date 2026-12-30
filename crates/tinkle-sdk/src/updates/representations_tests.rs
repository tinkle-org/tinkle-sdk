//! Encrypted Returning requests held at the page and each domain read.
use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::update::Change;
use syntra_core::proto::rpc_result::Outcome;
use tinkle_sdk_schema::methods::{
    accountservice::GET_PROFILE_PHOTOS, channelsservice::GET_CHANNELS, messagesservice::GET_CHATS,
    stickersservice::GET_STICKER_ASSETS,
};

const USER: &str = "user:42";

#[path = "representations_tests/pins.rs"]
mod pins;
#[path = "representations_tests/qualification.rs"]
mod qualification;

async fn start(db: &Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: 41,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(db).unwrap();
    if reader.position(&pass).await.unwrap().checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

fn reference() -> p::AssetReference {
    p::AssetReference {
        asset_id: 9,
        asset_version: u64::MAX,
    }
}

fn hints() -> Vec<p::Update> {
    [
        Change::ChatPhotoRepresentationChanged(p::ChatPhotoRepresentationChanged {
            chat_id: 7,
            photo_id: 11,
            main_file_id: 21,
            representation_revision: 2,
        }),
        Change::ProfilePhotoRepresentationChanged(p::ProfilePhotoRepresentationChanged {
            user_id: 8,
            photo_id: 12,
            main_file_id: 22,
            representation_revision: 2,
        }),
        Change::StickerAssetRepresentationChanged(p::StickerAssetRepresentationChanged {
            asset: Some(reference()),
            main_file_id: 23,
            representation_revision: 2,
        }),
    ]
    .into_iter()
    .map(|change| p::Update {
        change: Some(change),
    })
    .collect()
}

fn thumb(file_id: i64) -> Option<p::Thumbnail> {
    Some(p::Thumbnail {
        file_id,
        width: 8,
        height: 8,
    })
}

fn image(profile: i32) -> Option<p::ImageMetadata> {
    Some(p::ImageMetadata {
        width: 32,
        height: 32,
        format: 1,
        validation: Some(p::MediaValidation {
            profile,
            version: 1,
        }),
        ..Default::default()
    })
}

fn chat(rev: u64) -> p::Chat {
    p::Chat {
        chat_id: 7,
        chat_type: 1,
        title: "group".into(),
        photo: Some(p::ChatPhoto {
            photo_id: 11,
            file_id: 21,
            metadata: image(2),
            representation_revision: Some(rev),
            thumbnail: thumb(if rev == 1 { 31 } else { 41 }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn user(rev: u64) -> p::User {
    avatar(8, rev)
}

fn avatar(id: i64, rev: u64) -> p::User {
    p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id,
            name: Some("peer".into()),
            photo: Some(p::UserPhoto {
                photo_id: 12,
                file_id: 22,
                representation_revision: Some(rev),
                thumbnail: if rev == 1 { thumb(32) } else { None },
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}

fn gallery() -> p::GetProfilePhotosResponse {
    p::GetProfilePhotosResponse {
        photos: vec![p::ProfilePhoto {
            user_id: 8,
            photo_id: 12,
            file_id: 22,
            metadata: image(1),
            representation_revision: Some(2),
            ..Default::default()
        }],
        selected_photo_id: Some(12),
        gallery_revision: None,
    }
}

fn owner_gallery() -> p::GetProfilePhotosResponse {
    let mut g = gallery();
    g.gallery_revision = Some(7);
    g.photos[0].user_id = 42;
    g.photos.push(p::ProfilePhoto {
        user_id: 42,
        photo_id: 10,
        file_id: 50,
        thumbnail: thumb(51),
        ..Default::default()
    });
    g
}

fn owner_hint(photo_id: i64, main_file_id: i64, representation_revision: u64) -> p::Update {
    let hint = p::ProfilePhotoRepresentationChanged {
        user_id: 42,
        photo_id,
        main_file_id,
        representation_revision,
    };
    p::Update {
        change: Some(Change::ProfilePhotoRepresentationChanged(hint)),
    }
}

// The Returning test gateway has no protected account store. Supply only the
// synthetic binding here; exercise the actual withdrawal, read and page CAS.
async fn owner_step(
    reader: &Client,
    pass: &Pass,
    updates: Vec<p::Update>,
    next: &'static [u8],
) -> Result<(), TinkleError> {
    let (mut work, valid) = account_withdrawal(42, &updates);
    assert!(valid && work.slots == [11].into_iter().collect());
    assert!(updates.iter().any(requires_independent_withdrawal));
    work.scope = "account".into();
    work.profile_deployment = "trust".into();
    work.enrollment = "enrollment".into();
    let pos = reader.position(pass).await?;
    let pos = reader.withdraw_recipient_account(pos, &work).await?;
    let mut page = Page::new(pass.principal.clone());
    for update in updates {
        page.project(update.change.unwrap(), "test")?;
    }
    let (pos, guard) = page
        .representations
        .reconcile(reader, pass, pos, &mut page.applied)
        .await?;
    reader
        .cloud_db(move |db| {
            pos.commit(
                db,
                Transition::Page {
                    next,
                    partial: false,
                    applied: &page.applied,
                },
                || guard.as_ref().is_some_and(|g| g.current()),
            )
        })
        .await
}

async fn owner_page(server: &mut Gateway, response: p::GetProfilePhotosResponse) {
    server
        .request(
            GET_PROFILE_PHOTOS,
            p::GetProfilePhotosRequest { user_id: None },
        )
        .await
        .send(Outcome::Payload(response.encode_to_vec()))
        .unwrap();
}

#[tokio::test]
async fn mixed_owner_gallery_only_refreshes_the_exact_selected_avatar() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let ops = crate::cache_projector::project_entities_to_ops(&[avatar(42, 1)], &[]);
    db.hydrate_entity_snapshot(USER, &ops).unwrap();
    let (step, ()) = tokio::join!(
        owner_step(&reader, &pass, vec![owner_hint(12, 22, 2)], b"next"),
        owner_page(&mut server, owner_gallery())
    );
    step.unwrap();
    let mut g = owner_gallery();
    g.photos[1].metadata = image(1);
    g.photos[1].representation_revision = Some(3);
    let (step, ()) = tokio::join!(
        owner_step(&reader, &pass, vec![owner_hint(10, 50, 2)], b"done"),
        owner_page(&mut server, g)
    );
    step.unwrap();
    assert_eq!(
        db.get_user(USER, 42).unwrap().unwrap().proto,
        avatar(42, 2).encode_to_vec()
    );
    for file in [50, 51] {
        assert!(db.get_file(USER, "", file).unwrap().is_none());
        assert_eq!(db.file_refcount(USER, "", file).unwrap(), 0);
    }
    server.close(client).await;
}

#[tokio::test]
async fn ambiguous_or_foreign_owner_gallery_siblings_block_the_whole_page() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let ops = crate::cache_projector::project_entities_to_ops(&[avatar(42, 1)], &[]);
    db.hydrate_entity_snapshot(USER, &ops).unwrap();
    for case in 0..6 {
        let mut g = owner_gallery();
        match case {
            0 => g.photos[1].photo_id = 12,
            1 => g.photos[1].user_id = 8,
            2 => g.photos[1].file_id = 0,
            3 => g.photos[1].thumbnail = thumb(50),
            4 => g.selected_photo_id = Some(99),
            _ => g.photos[0].file_id = 50,
        }
        let (step, ()) = tokio::join!(
            owner_step(&reader, &pass, vec![owner_hint(12, 22, 2)], b"bad"),
            owner_page(&mut server, g)
        );
        assert!(step.is_err(), "case {case}");
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
        assert_eq!(db.file_refcount(USER, "", 32).unwrap(), 1);
    }
    server.close(client).await;
}

fn asset() -> p::StickerView {
    p::StickerView {
        id: 9,
        owner_id: 8,
        file_id: 23,
        asset_version: u64::MAX,
        representation_revision: Some(3),
        thumbnail: thumb(43),
        kind: 1,
        ..Default::default()
    }
}

fn seed(db: &Storage) {
    let ops = crate::cache_projector::project_entities_to_ops(&[user(1)], &[chat(1)]);
    db.hydrate_entity_snapshot(USER, &ops).unwrap();
    db.hydrate_entity_snapshot("user:43", &ops).unwrap();
    let old = p::StickerView {
        thumbnail: thumb(33),
        ..asset()
    };
    for pin in crate::cache_projector::project_stickers_to_ops(&[old]).entity_files {
        db.upsert_entity_file_ref(USER, &pin).unwrap();
    }
    db.save_journal(USER, "target:room:7", 17).unwrap();
}

fn check(db: &Storage, rev: u64) {
    assert_eq!(
        db.get_chat(USER, 7).unwrap().unwrap().proto,
        chat(rev).encode_to_vec()
    );
    assert_eq!(
        db.get_user(USER, 8).unwrap().unwrap().proto,
        user(rev).encode_to_vec()
    );
    assert_eq!(db.file_refcount(USER, "", 31).unwrap(), i64::from(rev == 1));
    assert_eq!(db.file_refcount(USER, "", 32).unwrap(), i64::from(rev == 1));
    assert_eq!(db.file_refcount(USER, "", 33).unwrap(), i64::from(rev == 1));
    assert_eq!(db.file_refcount(USER, "", 23).unwrap(), i64::from(rev == 1));
    assert_eq!(db.file_refcount(USER, "", 41).unwrap(), i64::from(rev != 1));
    assert_eq!(db.file_refcount(USER, "", 43).unwrap(), 0);
    assert_eq!(db.file_refcount("user:43", "", 31).unwrap(), 1);
    assert_eq!(db.load_journal(USER, "target:room:7").unwrap(), Some(17));
}

async fn room(server: &mut Gateway, chats: Vec<p::Chat>) {
    server
        .request(
            GET_CHANNELS,
            p::GetChannelsRequest {
                channel_ids: vec![7],
            },
        )
        .await
        .send(Outcome::Payload(vec![]))
        .unwrap();
    server
        .request(GET_CHATS, p::GetChatsRequest { chat_ids: vec![7] })
        .await
        .send(Outcome::Payload(
            p::GetChatsResponse { chats }.encode_to_vec(),
        ))
        .unwrap();
}

async fn profile(server: &mut Gateway, response: p::GetProfilePhotosResponse) {
    server
        .request(
            GET_PROFILE_PHOTOS,
            p::GetProfilePhotosRequest { user_id: Some(8) },
        )
        .await
        .send(Outcome::Payload(response.encode_to_vec()))
        .unwrap();
}

fn query() -> p::GetStickerAssetsRequest {
    p::GetStickerAssetsRequest {
        references: vec![reference()],
        ..Default::default()
    }
}

async fn assets(server: &mut Gateway, assets: Vec<p::StickerView>) {
    let result = p::GetStickerAssetsResponse { assets };
    server
        .request(GET_STICKER_ASSETS, query())
        .await
        .send(Outcome::Payload(result.encode_to_vec()))
        .unwrap();
}

#[tokio::test]
async fn recipient_representations_45_46_47_commit_with_checkpoint_and_invalidate_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    seed(&db);
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    for rollback in [true, false] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(b"cut", b"next", [hints(), hints()].concat())
                .await;
            room(&mut server, vec![chat(2)]).await;
            profile(&mut server, gallery()).await;
            check(&db, 1);
            assets(&mut server, vec![asset()]).await;
        });
        if rollback {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            check(&db, 1);
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            assert!(matches!(step, Ok(Step::Done)));
            check(&db, 2);
        }
    }
    server.close(client).await;
    drop((reader, sql, db));
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    check(&db, 2);
    let sql = rusqlite::Connection::open(&path).unwrap();
    let count = || {
        sql.query_row(
            "SELECT count(*) FROM sticker_items_v1 WHERE lane='exact'
             AND asset_id=9 AND version=? AND main=23",
            [u64::MAX.to_be_bytes()],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(count(), 1);
    let saved = reader.position(&pass).await.unwrap();
    assert_eq!(
        saved.sticker_asset(&db, 9, Some(u64::MAX)).unwrap(),
        Some(asset())
    );
    assert!(saved.sticker_asset(&db, 9, None).unwrap().is_none());
    let fence = db.capture_dialog_scope(USER).unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"next", b"empty", hints()).await;
        room(&mut server, vec![]).await;
        profile(&mut server, Default::default()).await;
        assets(&mut server, vec![]).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(count(), 0);
    assert!(saved.sticker_asset(&db, 9, Some(u64::MAX)).is_err());
    assert!(reader
        .position(&pass)
        .await
        .unwrap()
        .sticker_asset(&db, 9, Some(u64::MAX))
        .unwrap()
        .is_none());
    assert!(db.get_chat(USER, 7).unwrap().is_none());
    assert!(db.get_user(USER, 8).unwrap().is_none());
    assert_eq!(db.file_refcount(USER, "", 41).unwrap(), 0);
    assert_eq!(db.file_refcount(USER, "", 22).unwrap(), 0);
    let old = crate::cache_projector::project_entities_to_ops(&[user(2)], &[chat(2)]);
    assert!(db
        .hydrate_entity_snapshot_fenced(USER, &old, &fence)
        .is_err());
    server.close(client).await;
}

#[tokio::test]
async fn recipient_representations_malformed_denied_or_stale_never_publish_a_prefix() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    seed(&db);
    let deployment = reader.recipient_deployment().await.unwrap();
    for case in 0..12 {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            let mut page = hints();
            if case == 0 {
                page.push(p::Update {
                    change: Some(Change::StickerAssetRepresentationChanged(Default::default())),
                });
            }
            server.page(b"cut", b"bad", page).await;
            if case == 0 {
                return;
            }
            let mut group = chat(2);
            match case {
                1 => group.photo.as_mut().unwrap().photo_id += 1,
                2 => group.photo.as_mut().unwrap().thumbnail = thumb(21),
                _ => (),
            }
            room(&mut server, vec![group]).await;
            if case <= 2 {
                return;
            }
            let mut g = gallery();
            match case {
                3 => g.photos[0].file_id += 1,
                4 => g.gallery_revision = Some(1),
                5 => g.photos.push(g.photos[0].clone()),
                _ => (),
            }
            profile(&mut server, g).await;
            if case <= 5 {
                return;
            }
            let mut v = asset();
            match case {
                6 => v.asset_version -= 1,
                7 => v.representation_revision = Some(1),
                8 => {
                    let held = server.request(GET_STICKER_ASSETS, query()).await;
                    reader.live_mgr().await.unwrap().mark_action_hint();
                    let reply = p::GetStickerAssetsResponse { assets: vec![v] };
                    held.send(Outcome::Payload(reply.encode_to_vec())).unwrap();
                    return;
                }
                9 => v.file_id += 1,
                10 => v.thumbnail = thumb(23),
                _ => return deny(server.request(GET_STICKER_ASSETS, query()).await),
            }
            assets(&mut server, vec![v]).await;
        });
        assert!(step.is_err(), "case {case}");
        check(&db, 1);
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
    }
    server.close(client).await;
}

#[tokio::test]
async fn held_representation_read_cannot_replace_a_new_photo_or_advance_siblings() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    seed(&db);
    let mut replacement = chat(1);
    replacement.photo.as_mut().unwrap().photo_id = 99;
    let row = crate::cache_projector::encode_chat_row(&replacement).unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"bad", hints()).await;
        room(&mut server, vec![chat(2)]).await;
        profile(&mut server, gallery()).await;
        let held = server.request(GET_STICKER_ASSETS, query()).await;
        db.upsert_chat(USER, &row).unwrap();
        let reply = p::GetStickerAssetsResponse {
            assets: vec![asset()],
        };
        held.send(Outcome::Payload(reply.encode_to_vec())).unwrap();
    });
    assert!(step.is_err());
    assert_eq!(db.get_chat(USER, 7).unwrap().unwrap().proto, row.proto);
    assert_eq!(db.file_refcount(USER, "", 32).unwrap(), 1);
    assert_eq!(db.file_refcount(USER, "", 33).unwrap(), 1);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"cut"[..])
    );
    server.close(client).await;
}
