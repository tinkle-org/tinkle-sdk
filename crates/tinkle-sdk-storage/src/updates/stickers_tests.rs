use super::*;

#[test]
fn pack_membership_is_independent_of_installed_order_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("library");
    let open = || Storage::open(file.to_str().unwrap()).unwrap();
    let p = "user:42";
    let pass = Pass {
        principal: p.into(),
        incarnation: 0,
        id: 12,
    };
    let list = |db: &Storage, collection, kind, after| {
        let rev = db.chat_revision(p, 0, None).unwrap().unwrap();
        db.local_sticker_packs(
            p,
            "a",
            "account",
            rev,
            StickerPackWindow {
                collection,
                kind,
                after,
                limit: 1,
            },
        )
        .unwrap()
    };
    use StickerPackCollection::{Archived, Owned};
    let preview = |id, kind| p::StickerPackPreview {
        id,
        owner_id: 42,
        kind,
        name: format!("Pack {id}"),
        short_name: format!("pack{id}"),
        pack_revision: u64::MAX,
        published: id == 2,
        sticker_count: 1,
        covers: vec![p::StickerView {
            id,
            kind,
            owner_id: 42,
            file_id: id + 10,
            asset_version: u64::MAX,
            fallback_text: if kind == 2 {
                "🙂".into()
            } else {
                String::new()
            },
            ..Default::default()
        }],
    };
    {
        let db = open();
        pass.begin(&db).unwrap();
        let pos = || pass.position(&db, "a").unwrap();
        let refresh = || pos().foreground_stickers(&db, "account".into()).unwrap();
        let mut library = refresh();
        library.installed = Some(vec![]);
        pos()
            .commit_foreground_stickers(&db, &library, || true)
            .unwrap();
        // A cache that predates either list starts with unknown coverage.
        db.lock()
            .unwrap()
            .execute_batch("DROP TABLE sticker_positions_v1; DROP TABLE sticker_collections_v1")
            .unwrap();
        assert!(list(&db, Owned, None, None).is_none());
        let mut owned = refresh();
        owned.collection = Some(StickerCollectionRead::Owned(vec![
            preview(3, 2),
            preview(2, 1),
        ]));
        assert!(pos()
            .commit_foreground_stickers(&db, &owned, || false)
            .is_err());
        assert!(list(&db, Owned, None, None).is_none());
        pos()
            .commit_foreground_stickers(&db, &owned, || true)
            .unwrap();
        let mut archived = refresh();
        archived.collection = Some(StickerCollectionRead::Archived(vec![
            p::ArchivedPackEntry {
                pack: Some(preview(2, 1)),
                uninstalled_at: Some(Default::default()),
            },
        ]));
        pos()
            .commit_foreground_stickers(&db, &archived, || true)
            .unwrap();
        let mut installed = refresh();
        installed.installed = Some(vec![]);
        pos()
            .commit_foreground_stickers(&db, &installed, || true)
            .unwrap();
        let (first, next) = list(&db, Owned, None, None).unwrap();
        assert_eq!((first[0].id, next), (3, Some(0)));
        assert_eq!(first[0].covers[0].emoji, "🙂");
        assert_eq!(list(&db, Owned, None, next).unwrap().0[0].id, 2);
        let (filtered, next) = list(&db, Owned, Some(1), None).unwrap();
        assert_eq!((filtered[0].id, next), (2, None));
        let (archived, _) = list(&db, Archived, None, None).unwrap();
        assert_eq!(archived[0].archived_at_millis, Some(0));
        assert_eq!(archived[0].covers[0].version, u64::MAX);
        assert_eq!(pos().checkpoint(), None);
    }
    let db = open();
    let pos = || pass.position(&db, "a").unwrap();
    let refresh = || pos().foreground_stickers(&db, "account".into()).unwrap();
    assert_eq!(list(&db, Owned, None, None).unwrap().0[0].id, 3);
    let old = refresh();
    let mut replacement = refresh();
    replacement.collection = Some(StickerCollectionRead::Owned(vec![]));
    pos()
        .commit_foreground_stickers(&db, &replacement, || true)
        .unwrap();
    assert!(pos()
        .commit_foreground_stickers(&db, &old, || true)
        .is_err());
    assert!(list(&db, Owned, None, None).unwrap().0.is_empty());
    assert_eq!(list(&db, Archived, None, None).unwrap().0[0].id, 2);
    let mut invalid = refresh();
    for packs in [
        vec![preview(2, 1), preview(3, 2)],
        vec![preview(2, 1), preview(2, 1)],
        vec![p::StickerPackPreview {
            owner_id: 71,
            ..preview(2, 1)
        }],
    ] {
        invalid.collection = Some(StickerCollectionRead::Owned(packs));
        assert!(pos()
            .commit_foreground_stickers(&db, &invalid, || true)
            .is_err());
        assert!(list(&db, Owned, None, None).unwrap().0.is_empty());
    }
    pos()
        .commit(&db, Transition::Cut(b"begin"), || true)
        .unwrap();
    assert!(list(&db, Archived, None, None).is_none());
    assert!(list(&db, Owned, None, None).is_none());
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM sticker_positions_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn ordinary_library_has_no_checkpoint_and_cannot_cross_stores_or_reset() {
    let db = Storage::open_in_memory().unwrap();
    let p = "user:42";
    let pass = Pass {
        principal: p.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, "a").unwrap();
    let stage = || {
        let mut views = position()
            .foreground_stickers(&db, "account".into())
            .unwrap();
        views.installed = Some(vec![]);
        views.recent = Some(vec![]);
        views.favorite = Some(vec![]);
        views
    };
    let revision = || db.chat_revision(p, 0, None).unwrap().unwrap();
    let read = |account| db.local_sticker_library(p, "a", account, revision());
    let before = revision();
    let held = stage();
    assert!(position()
        .commit_foreground_stickers(&db, &stage(), || false)
        .is_err());
    assert_eq!(revision(), before);
    assert!(read(Some("account")).unwrap().recent.is_none());
    position()
        .commit_foreground_stickers(&db, &stage(), || true)
        .unwrap();
    assert!(position().checkpoint().is_none() && position().pending() == Pending::None);
    assert!(revision() > before);
    assert_eq!(read(Some("account")).unwrap().installed, Some(vec![]));
    assert!(read(Some("other")).is_err());
    assert!(read(None).is_err());
    assert!(position()
        .commit_foreground_stickers(&db, &held, || true)
        .is_err());
    let original = stage();
    stage().withdraw_catalog(&db, || true).unwrap();
    position()
        .commit_foreground_stickers(&db, &stage(), || true)
        .unwrap();
    assert!(original.withdraw_catalog(&db, || true).is_err());
    position()
        .commit(&db, Transition::Cut(b"start"), || true)
        .unwrap();
    assert!(read(Some("account")).unwrap().installed.is_none());
    position()
        .commit_foreground_stickers(&db, &stage(), || true)
        .unwrap();
    assert!(read(Some("account")).unwrap().recent.is_none());
    let pending = revision();
    position()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    assert!(revision() > pending);
    assert_eq!(read(Some("account")).unwrap().recent, Some(vec![]));
    db.clear_principal(p).unwrap();
    assert_eq!(
        db.lock()
            .unwrap()
            .query_row("SELECT count(*) FROM sticker_lists_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn competing_catalog_orders_share_one_commit_revision() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        id: 1,
        principal: "user:42".into(),
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, "a").unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let stage = |ids: [i64; 2]| {
        let mut view = position().sticker_refresh(&db, &pass, "a").unwrap();
        view.installed = Some(
            ids.into_iter()
                .map(|id| p::InstalledPackEntry {
                    pack: Some(p::StickerPackPreview {
                        id,
                        kind: id as i32,
                        owner_id: 42,
                        sticker_count: 1,
                        published: true,
                        name: format!("Pack {id}"),
                        short_name: format!("pack_{id}"),
                        pack_revision: 1,
                        ..Default::default()
                    }),
                    installed_at: None,
                })
                .collect(),
        );
        Applied {
            stickers: Some(Box::new(view)),
            ..Default::default()
        }
    };
    let apply = |applied: &Applied, next: &[u8]| {
        position().commit(
            &db,
            Transition::Page {
                next,
                partial: false,
                applied,
            },
            || true,
        )
    };
    apply(&stage([1, 2]), b"first").unwrap();
    let late = stage([1, 2]);
    apply(&stage([2, 1]), b"winner").unwrap();
    assert!(apply(&late, b"stale").is_err());
    let pos = position();
    assert_eq!(pos.checkpoint(), Some(&b"winner"[..]));
    let packs = pos.installed_sticker_packs(&db).unwrap().unwrap();
    assert_eq!(packs.iter().map(|x| x.id).collect::<Vec<_>>(), [2, 1]);
    assert!(pos.sticker_pack(&db, 1).unwrap().is_none());
}

#[test]
fn sticker_pack_rejects_reordered_equal_revision_and_rolls_back_withdrawal() {
    let db = Storage::open_in_memory().unwrap();
    let pass = Pass {
        id: 1,
        principal: "user:42".into(),
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, "a").unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let item = |id| p::StickerView {
        id,
        asset_version: 1,
        kind: 1,
        file_id: id + 100,
        owner_id: 7,
        ..Default::default()
    };
    let mut pack = p::StickerPackDetail {
        id: 8,
        name: "New".into(),
        short_name: "first_pack".into(),
        kind: 1,
        owner_id: 7,
        published: true,
        pack_revision: u64::MAX,
        sticker_count: 2,
        stickers: vec![item(5), item(3)],
        ..Default::default()
    };
    let commit = |views, next: &[u8], current| {
        let applied = Applied {
            stickers: Some(Box::new(views)),
            ..Default::default()
        };
        position().commit(
            &db,
            Transition::Page {
                next,
                partial: false,
                applied: &applied,
            },
            || current,
        )
    };
    let stage = || position().sticker_refresh(&db, &pass, "a").unwrap();
    let mut initial = stage();
    initial.packs.push((8, Some(pack.clone())));
    initial.recent = Some(vec![item(5), item(3)]);
    commit(initial, b"saved", true).unwrap();
    let mut conflict = stage();
    pack.stickers.reverse();
    conflict.packs.push((8, Some(pack)));
    assert!(commit(conflict, b"conflict", true).is_err());
    let members = || {
        let query =
            "SELECT count(*) FROM sticker_items_v1 WHERE (ordinal,asset_id) IN ((0,5),(1,3))";
        db.lock()
            .unwrap()
            .query_row(query, [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    for current in [false, true] {
        assert_eq!(members(), 4);
        assert_eq!(position().checkpoint(), Some(&b"saved"[..]));
        let mut withdrawal = stage();
        withdrawal.assets.push((5, Some(1), None));
        assert_eq!(commit(withdrawal, b"withdrawn", current).is_ok(), current);
    }
    assert_eq!(members(), 1);
    assert!(position().recent_stickers(&db).unwrap().is_none());
    assert_eq!(position().checkpoint(), Some(&b"withdrawn"[..]));
}

#[test]
fn sticker_scope_fences_reuse_regression_reset_and_wipe() {
    let db = Storage::open_in_memory().unwrap();
    let pass = |user: &str| {
        let pass = Pass {
            id: 1,
            principal: user.into(),
            incarnation: db.principal_cache_incarnation(user).unwrap(),
        };
        pass.begin(&db).unwrap();
        pass
    };
    let a = pass("user:42");
    let b = pass("user:43");
    let stage = |pass: &Pass, deployment: &str, version| {
        let pos = pass.position(&db, deployment).unwrap();
        let mut views = pos.sticker_refresh(&db, pass, deployment).unwrap();
        views.recent = Some(vec![]);
        views.assets.push((
            4,
            None,
            Some(p::StickerView {
                id: 4,
                kind: 1,
                owner_id: 7,
                file_id: 9,
                asset_version: version,
                ..Default::default()
            }),
        ));
        Applied {
            stickers: Some(Box::new(views)),
            ..Default::default()
        }
    };
    let commit = |pos: Position, applied: &Applied| {
        let next = if pos.checkpoint() == Some(b"saved") {
            b"later"
        } else {
            b"saved"
        };
        pos.commit(
            &db,
            Transition::Page {
                next,
                partial: false,
                applied,
            },
            || true,
        )
    };
    for (owner, deployment) in [(&a, "x"), (&a, "y"), (&b, "x")] {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            owner
                .position(&db, deployment)
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
        commit(
            owner.position(&db, deployment).unwrap(),
            &stage(owner, deployment, u64::MAX),
        )
        .unwrap();
    }
    let held = stage(&a, "x", u64::MAX);
    assert!(commit(b.position(&db, "x").unwrap(), &held).is_err());
    assert!(commit(a.position(&db, "y").unwrap(), &held).is_err());
    assert!(commit(a.position(&db, "x").unwrap(), &stage(&a, "x", 1)).is_err());
    let count = || {
        db.lock().unwrap().query_row(
            "SELECT count(*) FROM sticker_items_v1 JOIN sticker_lists_v1 USING(principal,deployment)
             WHERE recent=1 AND favorite=0 AND version=X'FFFFFFFFFFFFFFFF'",
            [], |r| r.get::<_, i64>(0),
        ).unwrap()
    };
    assert_eq!(count(), 3);
    a.position(&db, "x")
        .unwrap()
        .commit(&db, Transition::Reset(b"reset"), || true)
        .unwrap();
    assert_eq!(count(), 2);
    db.clear_principal("user:42").unwrap();
    assert_eq!(count(), 1);
    db.clear_principal("user:43").unwrap();
    assert_eq!(count(), 0);
}
