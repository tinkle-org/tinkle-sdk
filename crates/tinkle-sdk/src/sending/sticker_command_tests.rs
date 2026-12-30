use super::*;
use tinkle_sdk_schema::methods::stickersservice as s;

fn pack(ids: &[i64]) -> p::StickerPackDetail {
    p::StickerPackDetail {
        id: 7,
        name: "Animals".into(),
        short_name: "animals_1".into(),
        owner_id: 42,
        kind: 1,
        pack_revision: 9,
        sticker_count: ids.len() as i32,
        stickers: ids
            .iter()
            .map(|&id| p::StickerView {
                id,
                owner_id: 42,
                file_id: id + 50,
                kind: 1,
                asset_version: u64::MAX,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn detail(pack: p::StickerPackDetail) -> Vec<u8> {
    wire::message(1, pack.encode_to_vec())
}

fn create() -> p::CreatePackRequest {
    p::CreatePackRequest {
        name: "Animals".into(),
        short_name: "Animals_1".into(),
        kind: 1,
    }
}

fn draft() -> p::StickerPackDetail {
    p::StickerPackDetail {
        pack_revision: 1,
        ..pack(&[])
    }
}

fn add() -> p::AddPackAssetRequest {
    p::AddPackAssetRequest {
        pack_id: 7,
        expected_revision: 8,
        asset_id: 3,
        asset_version: u64::MAX,
    }
}

async fn raw(
    client: &Client,
    calls: &mut Calls,
    method: &str,
    payload: &[u8],
    reply: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    exchange(
        calls,
        method,
        payload,
        reply,
        client.call_raw(method, payload.to_vec(), 3000),
    )
    .await
}

fn commands() -> [(&'static str, Vec<u8>); 15] {
    [
        (s::INSTALL_PACK, vec![8, 7]),
        (s::UNINSTALL_PACK, vec![8, 7]),
        (s::REORDER_PACKS, vec![8, 7, 8, 3]),
        (s::SAVE_RECENT_STICKER, vec![8, 3]),
        (s::CLEAR_RECENT_STICKERS, vec![]),
        (s::TOGGLE_FAVORITE_STICKER, vec![8, 3]),
        (s::DELETE_STICKER_ASSET, vec![8, 3, 16, 8]),
        (s::CREATE_PACK, create().encode_to_vec()),
        (s::UPDATE_PACK, vec![8, 7, 18, 1, 65, 32, 8]),
        (s::DELETE_PACK, vec![8, 7, 16, 8]),
        (s::ADD_PACK_ASSET, add().encode_to_vec()),
        (s::REMOVE_PACK_ASSET, vec![8, 7, 16, 3, 24, 8]),
        (s::REORDER_PACK_ASSETS, vec![8, 7, 16, 3, 24, 8]),
        (s::PUBLISH_PACK, vec![8, 7, 16, 8]),
        (s::UNPUBLISH_PACK, vec![8, 7, 16, 8]),
    ]
}

#[tokio::test]
async fn sticker_commands_preserve_refusal_or_unknown_loss_without_replay() {
    for (method, request) in commands() {
        let (client, host, mut calls) = connected(None).await;
        let before = crate::CancelToken::new();
        before.cancel();
        assert_eq!(
            client
                .call_raw_cancellable(method, request.clone(), 3000, &before)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
        assert!(calls.is_empty());
        for denied in [true, false] {
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                e = &mut work => panic!("missing {method}: {e:?}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.method, method);
            assert_eq!(sent.payload, request);
            if denied {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::Aborted as i32,
                        message: "private".into(),
                    }))
                    .unwrap();
            } else {
                host.suspend();
            }
            let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
            if denied {
                assert_eq!(error.code(), crate::ErrorCode::Aborted);
                assert!(!error.to_string().contains("private"));
                assert!(!error.is_unknown_outcome());
            } else {
                assert!(error.is_unknown_outcome(), "{method}: {error}");
            }
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn held_private_receipt_cannot_cross_a_wipe_or_sign_out() {
    for logout in [false, true] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let stickers = client.stickers();
        let mut work = Box::pin(stickers.create_pack(create()));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing draft"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, s::CREATE_PACK);
        if logout {
            client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
        } else {
            db.clear_principal(OWNER).unwrap();
        }
        let seed =
            crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                .unwrap();
        let generation = db.capture_message_scope(OWNER, ROOM).unwrap().generation();
        db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, generation)
            .unwrap();
        let _ = reply.send(Outcome::Payload(wire::joined([
            detail(draft()),
            removal(2, 100),
        ])));
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn generic_sticker_command_honors_independent_recents_hint_not_the_bad_receipt() {
    let (client, host, mut calls) = connected(None).await;
    // Complete InitConnect before holding two calls on the same connection.
    raw(&client, &mut calls, s::GET_RECENT_STICKERS, &[], vec![])
        .await
        .unwrap();
    let mut older = Box::pin(client.call_raw(s::GET_RECENT_STICKERS, vec![], 3000));
    let (read, held) = tokio::select! {
        _ = &mut older => panic!("missing read"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(read.method, s::GET_RECENT_STICKERS);
    let request = p::InstallPackRequest { pack_id: 7 };
    let recent = sibling(2, Change::RecentStickersChanged(Default::default()));
    let bad = wire::joined([recent.clone(), vec![8, 1, 8, 0], recent]);
    let before = client
        .session_generation()
        .unwrap()
        .sticker_recents
        .load(Ordering::SeqCst);
    let result = exchange(
        &mut calls,
        s::INSTALL_PACK,
        &request.encode_to_vec(),
        bad,
        async {
            let reply: p::InstallPackResponse = client
                .messages()
                .call(s::INSTALL_PACK, &request, 3000)
                .await?;
            Ok(reply.encode_to_vec())
        },
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    assert_eq!(
        client
            .session_generation()
            .unwrap()
            .sticker_recents
            .load(Ordering::SeqCst),
        before + 1
    );
    held.send(Outcome::Payload(vec![])).unwrap();
    assert!(matches!(older.await, Err(TinkleError::Sync(_))));
    assert!(
        raw(&client, &mut calls, s::GET_RECENT_STICKERS, &[], vec![])
            .await
            .unwrap()
            .is_empty()
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn canceled_sticker_waiter_leaves_only_the_original_withdrawal_after_reopen() {
    for (method, request) in commands() {
        tokio::time::timeout(WAIT, interrupted(method, request))
            .await
            .unwrap();
    }
}

pub(super) async fn interrupted(method: &str, request: Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stickers.sqlite");
    let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let seed =
        crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0)).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
        .unwrap();
    let chat = p::Chat {
        chat_id: 9,
        title: "unrelated".into(),
        chat_type: p::ChatType::Group as i32,
        ..Default::default()
    };
    db.upsert_chat(
        OWNER,
        &crate::cache_projector::encode_chat_row(&chat).unwrap(),
    )
    .unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_room BEFORE DELETE ON chats
        BEGIN SELECT RAISE(ABORT,'held'); END;",
    )
    .unwrap();
    let token = crate::CancelToken::new();
    let mut work = Box::pin(client.call_raw_cancellable(method, request.clone(), 3000, &token));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing {method}"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    assert_eq!(sent.payload, request);
    let tag = if matches!(
        method,
        s::CLEAR_RECENT_STICKERS
            | s::TOGGLE_FAVORITE_STICKER
            | tinkle_sdk_schema::methods::socialservice::PUBLISH_DAILY
            | tinkle_sdk_schema::methods::boostsservice::APPLY_BOOSTS
            | tinkle_sdk_schema::methods::paymentsservice::CREATE_INVOICE
            | tinkle_sdk_schema::methods::paymentsservice::VERIFY_STORE_PURCHASE
            | tinkle_sdk_schema::methods::callsservice::DELETE_CALL_HISTORY
    ) {
        3
    } else if tinkle_sdk_schema::methods::is_call_control(method) {
        use tinkle_sdk_schema::methods::callsservice as calls;
        match method {
            calls::CREATE_GROUP_CALL
            | calls::JOIN_GROUP_CALL
            | calls::INVITE_GROUP_CALL_PARTICIPANTS
            | calls::RESTART_GROUP_CALL_CONNECTION
            | calls::START_CALL_PRESENTATION => 2,
            _ => 1,
        }
    } else if matches!(
        method,
        tinkle_sdk_schema::methods::callsservice::DECLINE_CALL
            | tinkle_sdk_schema::methods::callsservice::CANCEL_CALL
            | tinkle_sdk_schema::methods::callsservice::END_CALL
            | tinkle_sdk_schema::methods::callsservice::REPORT_CALL_CONNECTION_STATE
            | tinkle_sdk_schema::methods::callsservice::SET_CALL_MEDIA_STATE
    ) || tinkle_sdk_schema::methods::is_social_edit(method)
        && method != tinkle_sdk_schema::methods::socialservice::SAVE_DAILY_AS_POST
    {
        1
    } else {
        2
    };
    let held = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Payload(wire::joined([
            removal(tag, 100),
            addition(tag),
            wire::message(tag, [255]),
            sibling(tag, Change::ChatRemoved(p::ChatRemoved { chat_id: 9 })),
            vec![8, 1, 8, 0],
            removal(tag, 100),
        ])))
        .unwrap();
    tokio::select! {
        _ = &mut work => panic!("premature {method}"),
        wait = tokio::time::timeout(WAIT, async {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        }) => wait.unwrap(),
    }
    token.cancel();
    assert_eq!(work.await.unwrap_err().code(), crate::ErrorCode::Cancelled);
    drop(held);
    // Failure of the independent room write does not block the message removal.
    while !db.cached_message_ids(OWNER, ROOM).unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    assert!(db.get_chat(OWNER, 9).unwrap().is_some());
    assert!(client.cache_read_admission(rpc::GET_CHATS, OWNER).is_err());
    sql.execute_batch("DROP TRIGGER reject_room").unwrap();
    drop(sql);
    tokio::time::timeout(WAIT, async {
        while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    drop(client);
    drop(db);
    let db = open();
    assert!(db.get_chat(OWNER, 9).unwrap().is_none());
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(21));
}

#[tokio::test]
async fn only_noops_can_leave_impossible_prior_membership() {
    let (client, host, mut calls) = connected(None).await;
    let full: Vec<i64> = (10..110).collect();
    for (method, payload, mut current) in [
        (s::REMOVE_PACK_ASSET, vec![8, 7, 16, 3, 24, 8], pack(&full)),
        (s::REORDER_PACK_ASSETS, vec![8, 7, 16, 3, 24, 8], pack(&[3])),
        (s::REORDER_PACK_ASSETS, vec![8, 7, 24, 8], pack(&[])),
        (s::UNPUBLISH_PACK, vec![8, 7, 16, 8], pack(&[])),
    ] {
        assert!(matches!(
            raw(
                &client,
                &mut calls,
                method,
                &payload,
                detail(current.clone())
            )
            .await,
            Err(TinkleError::Codec(_))
        ));
        current.pack_revision = 8;
        let reply = detail(current);
        assert_eq!(
            raw(&client, &mut calls, method, &payload, reply.clone())
                .await
                .unwrap(),
            reply
        );
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn sticker_selectors_reject_merged_or_invalid_fields_before_dispatch() {
    let (client, host, mut calls) = connected(None).await;
    for (method, payload) in [
        (s::INSTALL_PACK, vec![8, 0, 8, 7]),
        (s::UNINSTALL_PACK, vec![]),
        (s::REORDER_PACKS, vec![8, 7, 8, 7]),
        (s::SAVE_RECENT_STICKER, vec![8, 7, 16, 2]),
        (s::CLEAR_RECENT_STICKERS, vec![8, 1]),
        (s::TOGGLE_FAVORITE_STICKER, vec![8, 7, 16, 0, 16, 1]),
        (s::DELETE_STICKER_ASSET, vec![8, 7]),
        (
            s::CREATE_PACK,
            p::CreatePackRequest {
                kind: 3,
                ..create()
            }
            .encode_to_vec(),
        ),
        (s::UPDATE_PACK, vec![8, 7, 32, 1]),
        (s::DELETE_PACK, vec![8, 7, 16, 0]),
        (
            s::ADD_PACK_ASSET,
            p::AddPackAssetRequest {
                asset_version: 0,
                ..add()
            }
            .encode_to_vec(),
        ),
        (s::REMOVE_PACK_ASSET, vec![8, 7, 24, 1]),
        (
            s::REORDER_PACK_ASSETS,
            p::ReorderPackAssetsRequest {
                pack_id: 7,
                expected_revision: 8,
                asset_ids: (1..=101).collect(),
            }
            .encode_to_vec(),
        ),
        (s::PUBLISH_PACK, vec![8, 7, 16, 8, 16, 9]),
        (s::UNPUBLISH_PACK, vec![16, 1]),
    ] {
        assert!(
            matches!(
                client.call_raw(method, payload, 250).await,
                Err(TinkleError::Codec(_))
            ),
            "{method}"
        );
        assert!(calls.is_empty());
    }
    let original = [16, 0, 8, 7]; // Explicit false and noncanonical field order.
    assert_eq!(
        raw(
            &client,
            &mut calls,
            s::TOGGLE_FAVORITE_STICKER,
            &original,
            vec![8, 1]
        )
        .await
        .unwrap(),
        [8, 1]
    );
    for (method, payload, bad) in [
        (s::TOGGLE_FAVORITE_STICKER, &original[..], vec![8, 1, 16, 1]),
        (s::TOGGLE_FAVORITE_STICKER, &[8, 7, 16, 1], vec![8, 1]),
        (s::CLEAR_RECENT_STICKERS, &[], vec![8, 1, 16, 201, 1]),
        (s::CLEAR_RECENT_STICKERS, &[], vec![16, 1]),
        (s::SAVE_RECENT_STICKER, &[8, 7], vec![8, 2]),
    ] {
        assert!(matches!(
            raw(&client, &mut calls, method, payload, bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(
        raw(&client, &mut calls, s::INSTALL_PACK, &[8, 7], addition(2))
            .await
            .unwrap()
            .is_empty()
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn authoring_rejects_foreign_drafts_bad_versions_wrong_order_or_publication() {
    let (client, host, mut calls) = connected(None).await;
    let mut wrong_version = pack(&[5, 3]);
    wrong_version.stickers[1].asset_version -= 1;
    let mut foreign = pack(&[5, 3]);
    foreign.stickers[0].owner_id = 43;
    let mut mixed = pack(&[5, 3]);
    mixed.stickers[0].kind = 2;
    let mut invalid_output = pack(&[5, 3]);
    invalid_output.stickers[1].representation_revision = Some(0);
    for bad in [
        wrong_version,
        foreign,
        mixed,
        invalid_output,
        pack(&[3, 5]),
        pack(&[3, 3]),
        pack(&[]),
        p::StickerPackDetail {
            pack_revision: 7,
            ..pack(&[3])
        },
        p::StickerPackDetail {
            pack_revision: 10,
            ..pack(&[3])
        },
        p::StickerPackDetail {
            published: true,
            ..pack(&[3])
        },
        p::StickerPackDetail {
            id: 8,
            ..pack(&[3])
        },
        p::StickerPackDetail {
            sticker_count: 0,
            ..pack(&[3])
        },
    ] {
        assert!(matches!(
            raw(
                &client,
                &mut calls,
                s::ADD_PACK_ASSET,
                &add().encode_to_vec(),
                detail(bad)
            )
            .await,
            Err(TinkleError::Codec(_))
        ));
    }
    for (method, request, pack) in [
        (
            s::CREATE_PACK,
            create().encode_to_vec(),
            p::StickerPackDetail {
                owner_id: 43,
                ..draft()
            },
        ),
        (
            s::UPDATE_PACK,
            p::UpdatePackRequest {
                pack_id: 7,
                expected_revision: 8,
                name: Some("Other".into()),
                short_name: None,
            }
            .encode_to_vec(),
            pack(&[]),
        ),
        (s::REMOVE_PACK_ASSET, vec![8, 7, 16, 3, 24, 8], pack(&[3])),
        (
            s::REORDER_PACK_ASSETS,
            vec![8, 7, 16, 3, 16, 5, 24, 8],
            pack(&[5, 3]),
        ),
        (s::PUBLISH_PACK, vec![8, 7, 16, 8], pack(&[3])),
        (
            s::PUBLISH_PACK,
            vec![8, 7, 16, 8],
            p::StickerPackDetail {
                published: true,
                ..pack(&[])
            },
        ),
        (
            s::UNPUBLISH_PACK,
            vec![8, 7, 16, 8],
            p::StickerPackDetail {
                published: true,
                ..pack(&[3])
            },
        ),
    ] {
        for bad in [vec![], detail(pack)] {
            assert!(
                matches!(
                    raw(&client, &mut calls, method, &request, bad).await,
                    Err(TinkleError::Codec(_))
                ),
                "{method}"
            );
        }
    }
    // A no-op does not append an already pinned member or wrap a full-width revision.
    let req = p::AddPackAssetRequest {
        expected_revision: u64::MAX,
        ..add()
    };
    let reply = detail(p::StickerPackDetail {
        pack_revision: u64::MAX,
        ..pack(&[3, 5])
    });
    assert_eq!(
        raw(
            &client,
            &mut calls,
            s::ADD_PACK_ASSET,
            &req.encode_to_vec(),
            reply.clone()
        )
        .await
        .unwrap(),
        reply
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn typed_and_raw_sticker_receipts_isolate_private_hints_and_preserve_the_command() {
    let (client, host, mut calls) = connected(None).await;
    let mgr = client.live_mgr().await.unwrap();
    macro_rules! run {
        ($method:ident, $call:ident, $request:expr, $receipt:expr, $tag:literal, $change:expr) => {{
            let request = $request;
            let payload = request.encode_to_vec();
            let receipt = $receipt;
            let private = sibling($tag, $change);
            let repair = sibling(
                $tag,
                Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
                    target: TARGET,
                    message_ids: vec![4],
                }),
            );
            let before = mgr.action_hint_revision();
            let mixed = wire::joined([
                repair.clone(),
                private.clone(),
                wire::message($tag, [255]),
                wire::message($tag, wire::message(999, [])),
                receipt.clone(),
                private.clone(),
                repair,
                sibling(
                    $tag,
                    Change::StickerPackChanged(p::StickerPackChanged {
                        pack_id: 0,
                        pack_revision: Some(0),
                    }),
                ),
                addition($tag),
                wire::message($tag, []),
            ]);
            let returned = exchange(&mut calls, s::$method, &payload, mixed, async {
                Ok(client.stickers().$call(request).await?.encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(returned, wire::joined([receipt.clone(), private]));
            assert_eq!(mgr.action_hint_revision(), before + 1);
            let raw = || client.call_raw(s::$method, payload.clone(), 3000);
            assert_eq!(
                exchange(&mut calls, s::$method, &payload, receipt.clone(), raw())
                    .await
                    .unwrap(),
                receipt
            );
            assert!(matches!(
                exchange(&mut calls, s::$method, &payload, receipt.repeat(2), raw()).await,
                Err(TinkleError::Codec(_))
            ));
        }};
    }
    let installed = || Change::InstalledPacksChanged(Default::default());
    let recent = || Change::RecentStickersChanged(Default::default());
    let changed = || {
        Change::StickerPackChanged(p::StickerPackChanged {
            pack_id: 7,
            pack_revision: None,
        })
    };
    run!(
        INSTALL_PACK,
        install_pack,
        p::InstallPackRequest { pack_id: 7 },
        vec![8, 1],
        2,
        installed()
    );
    run!(
        UNINSTALL_PACK,
        uninstall_pack,
        p::UninstallPackRequest { pack_id: 7 },
        vec![8, 1],
        2,
        installed()
    );
    run!(
        REORDER_PACKS,
        reorder_packs,
        p::ReorderPacksRequest {
            pack_ids: vec![7, 3]
        },
        vec![8, 1],
        2,
        installed()
    );
    run!(
        SAVE_RECENT_STICKER,
        save_recent_sticker,
        p::SaveRecentStickerRequest {
            sticker_id: 3,
            unsave: true
        },
        vec![8, 1],
        2,
        recent()
    );
    run!(
        CLEAR_RECENT_STICKERS,
        clear_recent_stickers,
        p::ClearRecentStickersRequest {},
        vec![8, 1, 16, 200, 1],
        3,
        recent()
    );
    run!(
        TOGGLE_FAVORITE_STICKER,
        toggle_favorite_sticker,
        p::ToggleFavoriteStickerRequest {
            sticker_id: 3,
            is_favorite: true
        },
        vec![8, 1, 16, 1],
        3,
        Change::FavoriteStickersChanged(Default::default())
    );
    run!(
        DELETE_STICKER_ASSET,
        delete_sticker_asset,
        p::DeleteStickerAssetRequest {
            asset_id: 3,
            expected_version: u64::MAX
        },
        vec![8, 1],
        2,
        Change::StickerAssetChanged(p::StickerAssetChanged {
            asset_id: 3,
            asset_version: Some(u64::MAX)
        })
    );
    run!(
        CREATE_PACK,
        create_pack,
        create(),
        detail(draft()),
        2,
        changed()
    );
    run!(
        UPDATE_PACK,
        update_pack,
        p::UpdatePackRequest {
            pack_id: 7,
            name: Some("Animals".into()),
            short_name: None,
            expected_revision: 8
        },
        detail(pack(&[3])),
        2,
        changed()
    );
    run!(
        DELETE_PACK,
        delete_pack,
        p::DeletePackRequest {
            pack_id: 7,
            expected_revision: 8
        },
        vec![8, 1],
        2,
        changed()
    );
    run!(
        ADD_PACK_ASSET,
        add_pack_asset,
        add(),
        detail(pack(&[5, 3])),
        2,
        changed()
    );
    run!(
        REMOVE_PACK_ASSET,
        remove_pack_asset,
        p::RemovePackAssetRequest {
            pack_id: 7,
            asset_id: 3,
            expected_revision: 8
        },
        detail(pack(&[5])),
        2,
        changed()
    );
    run!(
        REORDER_PACK_ASSETS,
        reorder_pack_assets,
        p::ReorderPackAssetsRequest {
            pack_id: 7,
            asset_ids: vec![5, 3],
            expected_revision: 8
        },
        detail(pack(&[5, 3])),
        2,
        changed()
    );
    run!(
        PUBLISH_PACK,
        publish_pack,
        p::PublishPackRequest {
            pack_id: 7,
            expected_revision: 8
        },
        detail(p::StickerPackDetail {
            published: true,
            ..pack(&[5])
        }),
        2,
        changed()
    );
    run!(
        UNPUBLISH_PACK,
        unpublish_pack,
        p::UnpublishPackRequest {
            pack_id: 7,
            expected_revision: 8
        },
        detail(pack(&[5])),
        2,
        changed()
    );
    client.close().await;
    host.close().await;
}
