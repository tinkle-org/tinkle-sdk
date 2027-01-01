use super::*;
use crate::chats::{
    LocalCoverage,
    StickerPackCollection::{Archived, Owned},
    StickerPackFilter::{All, CustomEmoji, Sticker},
};
use tinkle_sdk_schema::methods::stickersservice as rpc;
use tinkle_sdk_schema::methods::{
    analyticsservice::GET_ANALYTICS_ACCESS, boostsservice::GET_MY_BOOSTS,
    paymentsservice::GET_MY_ENTITLEMENTS, socialservice::LIST_POST_FEED,
};

fn preview(id: i64) -> p::StickerPackPreview {
    p::StickerPackPreview {
        id,
        owner_id: 42,
        kind: if id == 30 { 2 } else { 1 },
        name: format!("Drawing {id}"),
        short_name: format!("draft_{id}"),
        pack_revision: u64::MAX,
        ..Default::default()
    }
}

fn owned(id: i64, next: Option<&str>) -> Vec<u8> {
    p::GetOwnedPacksResponse {
        packs: vec![preview(id)],
        next_cursor: next.map(str::to_owned),
    }
    .encode_to_vec()
}

fn archived(id: i64, has_more: bool) -> Vec<u8> {
    p::GetArchivedPacksResponse {
        packs: vec![p::ArchivedPackEntry {
            pack: Some(preview(id)),
            uninstalled_at: Some(prost_types::Timestamp {
                seconds: 45,
                nanos: 123_000_000,
            }),
        }],
        has_more,
    }
    .encode_to_vec()
}

pub(super) fn answer(request: &RpcRequest) -> Option<Vec<u8>> {
    let bytes = request.payload.as_slice();
    Some(match request.method.as_str() {
        GET_ANALYTICS_ACCESS => {
            let request = p::GetAnalyticsAccessRequest::decode(bytes).unwrap();
            assert_eq!(
                request.subject.and_then(|s| s.subject),
                Some(p::analytics_subject::Subject::PostId(57))
            );
            p::GetAnalyticsAccessResponse {
                metrics: vec![6],
                granularities: vec![1],
                supported_period: None,
            }
            .encode_to_vec()
        }
        rpc::GET_OWNED_PACKS => {
            let page = p::GetOwnedPacksRequest::decode(bytes).unwrap();
            assert_eq!((page.kind, page.limit), (0, 50));
            match page.cursor.as_deref() {
                None => owned(30, Some("second")),
                Some("second") => owned(20, None),
                _ => panic!("unexpected owner continuation"),
            }
        }
        rpc::GET_ARCHIVED_PACKS => {
            let page = p::GetArchivedPacksRequest::decode(bytes).unwrap();
            assert_eq!((page.kind, page.limit), (0, 50));
            match page.offset_id {
                0 => archived(17, true),
                17 => archived(31, false),
                _ => panic!("archive must follow the last pack ID"),
            }
        }
        rpc::GET_PACK => {
            let v = preview(p::GetPackRequest::decode(bytes).unwrap().pack_id);
            p::GetPackResponse {
                pack: Some(p::StickerPackDetail {
                    id: v.id,
                    name: v.name,
                    short_name: v.short_name,
                    owner_id: v.owner_id,
                    kind: v.kind,
                    pack_revision: v.pack_revision,
                    ..Default::default()
                }),
            }
            .encode_to_vec()
        }
        _ => return None,
    })
}

async fn fixture(path: &str, hold_account: Option<&'static str>) -> Fixture {
    Fixture::with_plan(
        path,
        4_102_444_800,
        None,
        Plan {
            ordinary: true,
            release_lists: true,
            pack_lists: true,
            hold_account,
            ..Default::default()
        },
    )
    .await
}

async fn ready(f: &Fixture) {
    timeout(WAIT, async {
        while f.client.cloud_sync_status().await != Status::CaughtUp {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn held(f: &mut Fixture, method: &str) -> (RpcRequest, Reply) {
    let (request, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, method);
    (request, reply)
}

fn attempts(f: &Fixture, method: &str) -> usize {
    f.plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .filter(|s| s.as_str() == method)
        .count()
}

#[tokio::test]
async fn owner_and_archive_are_independent_committed_pages_with_local_continuations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("library");
    let path = path.to_str().unwrap();
    let mut f = fixture(path, Some(rpc::GET_OWNED_PACKS)).await;
    let (first, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap();
    release.send(answer(&first).unwrap()).unwrap();
    let (second, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    assert_eq!(
        p::GetOwnedPacksRequest::decode(&*second.payload)
            .unwrap()
            .cursor
            .as_deref(),
        Some("second")
    );
    let unknown = f
        .client
        .local_sticker_packs(Owned, All, None, 1)
        .await
        .unwrap();
    assert!(
        unknown.packs.is_empty()
            && unknown.next.is_none()
            && unknown.coverage == LocalCoverage::Unknown
    );
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_ARCHIVED_PACKS);
    release.send(answer(&second).unwrap()).unwrap();
    let (first, release) = held(&mut f, rpc::GET_ARCHIVED_PACKS).await;
    let changed = timeout(WAIT, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(changed.revision > before.revision);
    let page = f
        .client
        .local_sticker_packs(Owned, All, None, 1)
        .await
        .unwrap();
    assert_eq!(page.packs[0].id, 30);
    let cursor = page.next.unwrap();
    assert!(cursor.starts_with("local:"));
    let last = f
        .client
        .local_sticker_packs(Owned, All, Some(cursor.clone()), 1)
        .await
        .unwrap();
    assert!(last.next.is_none() && last.packs[0].id == 20);
    for (list, kind) in [(Archived, All), (Owned, CustomEmoji)] {
        assert!(f
            .client
            .local_sticker_packs(list, kind, Some(cursor.clone()), 1)
            .await
            .is_err());
    }
    release.send(answer(&first).unwrap()).unwrap();
    let (second, release) = held(&mut f, rpc::GET_ARCHIVED_PACKS).await;
    assert_eq!(
        p::GetArchivedPacksRequest::decode(&*second.payload)
            .unwrap()
            .offset_id,
        17
    );
    assert_eq!(
        f.client
            .local_sticker_packs(Archived, All, None, 10)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Unknown
    );
    f.plan.lock().unwrap().hold_account = None;
    release.send(answer(&second).unwrap()).unwrap();
    ready(&f).await;
    assert!(f
        .client
        .local_sticker_packs(Owned, All, Some(cursor), 1)
        .await
        .is_err());
    let page = f
        .client
        .local_sticker_packs(Archived, Sticker, None, 10)
        .await
        .unwrap();
    assert_eq!(page.coverage, LocalCoverage::Complete);
    assert_eq!(
        page.packs.iter().map(|p| p.id).collect::<Vec<_>>(),
        [17, 31]
    );
    assert_eq!(page.packs[0].archived_at_millis, Some(45123));
    assert_eq!(attempts(&f, rpc::GET_OWNED_PACKS), 2);
    assert_eq!(attempts(&f, rpc::GET_ARCHIVED_PACKS), 2);
    assert_eq!(attempts(&f, LIST_UPDATES), 0);
    observer.stop();
    f.stop().await;
    let f = fixture(path, Some(rpc::GET_OWNED_PACKS)).await;
    let page = f
        .client
        .local_sticker_packs(Owned, CustomEmoji, None, 10)
        .await
        .unwrap();
    assert_eq!(
        (page.packs[0].id, page.packs[0].pack_revision),
        (30, u64::MAX)
    );
    assert_eq!(page.packs.len(), 1);
    f.stop().await;
}

#[tokio::test]
async fn unavailable_pack_list_does_not_disable_other_pack_reads() {
    let dir = tempfile::tempdir().unwrap();
    for (missing, present) in [
        (rpc::GET_OWNED_PACKS, rpc::GET_ARCHIVED_PACKS),
        (rpc::GET_ARCHIVED_PACKS, rpc::GET_OWNED_PACKS),
    ] {
        let path = dir.path().join(if missing == rpc::GET_OWNED_PACKS {
            "owner"
        } else {
            "archive"
        });
        let mut f = fixture(path.to_str().unwrap(), Some(missing)).await;
        let (_, release) = held(&mut f, missing).await;
        release
            .0
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::Unimplemented as i32,
                ..Default::default()
            }))
            .unwrap();
        ready(&f).await;
        let (missing_list, other) = if missing == rpc::GET_OWNED_PACKS {
            (Owned, Archived)
        } else {
            (Archived, Owned)
        };
        assert_eq!(
            f.client
                .local_sticker_packs(missing_list, All, None, 10)
                .await
                .unwrap()
                .coverage,
            LocalCoverage::Unknown
        );
        assert_eq!(
            f.client
                .local_sticker_packs(other, All, None, 10)
                .await
                .unwrap()
                .packs
                .len(),
            2
        );
        assert_eq!(
            f.client.local_sticker_library().await.unwrap().installed,
            Some(vec![])
        );
        assert_eq!(attempts(&f, missing), 1);
        assert_eq!(attempts(&f, present), 2);
        assert_eq!(attempts(&f, rpc::GET_PACK), 2);
        f.stop().await;
    }
}

#[tokio::test]
async fn held_catalog_does_not_block_private_refresh_or_visibility_withdrawal() {
    use crate::chats::analytics::{ReportQuery, ReportSubject};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared");
    let mut f = fixture(path.to_str().unwrap(), Some(rpc::GET_OWNED_PACKS)).await;
    let (first, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    release.send(answer(&first).unwrap()).unwrap();
    let (_, last) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    let g = f.client.session_generation().unwrap();
    let reads = [
        LIST_POST_FEED,
        GET_MY_ENTITLEMENTS,
        GET_MY_BOOSTS,
        h::GET_CONFIG,
    ];
    let counts = |fixture: &Fixture| reads.map(|method| attempts(fixture, method));
    timeout(Duration::from_secs(3), async {
        while counts(&f).contains(&0)
            || g.cloud.confirmation().is_none()
            || g.daily_pending()
            || g.billing_pending()
        {
            sleep(Duration::from_millis(10)).await;
        }
        let before = counts(&f);
        assert_eq!(f.row().1, service(300));
        let initial = f.client.local_billing_summary().await.unwrap();
        assert_eq!(initial.coverage.unwrap().revision, 1);
        let q = ReportQuery {
            subject: ReportSubject::Post,
            subject_id: 57,
            room_id: None,
            start_seconds: 0,
            end_seconds: 86400,
        };
        f.client.request_analytics_access(42, q).await.unwrap();
        let report = f.client.local_analytics(42, q, None).await.unwrap();
        assert!(report.access.is_some());
        let entries = [
            Change::PostLikesChanged(p::PostLikesChanged { post_id: 57 }),
            Change::MyEntitlementsChanged(p::MyEntitlementsChanged { revision: 12 }),
            Change::StickerPackChanged(p::StickerPackChanged {
                pack_id: 30,
                pack_revision: Some(9),
            }),
        ]
        .map(|change| p::Update {
            change: Some(change),
        });
        {
            let mut plan = f.plan.lock().unwrap();
            plan.ledger = Some(ledger::History::default());
            plan.hold = true;
        }
        g.daily_changes(&entries);
        g.profile_hint(&entries);
        g.cloud.hint();
        assert!(!f.client.analytics_current(42, report.revision));
        let (config, settings, _) = f.pair().await;
        f.plan.lock().unwrap().hold = false;
        config.send(service(411)).unwrap();
        settings.send(app()).unwrap();
        while counts(&f).iter().zip(before).any(|(&new, old)| new <= old)
            || f.row().1 != service(411)
            || g.daily_pending()
            || g.billing_pending()
        {
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(attempts(&f, GET_ANALYTICS_ACCESS), 1);
        assert_eq!(attempts(&f, rpc::GET_OWNED_PACKS), 2);
        assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
        let latest = f.client.local_billing_details().await.unwrap();
        let coverage = latest.summary.coverage.unwrap();
        assert_eq!(coverage.revision, 12);
        assert!(coverage.checkout_unresolved && !coverage.can_request_checkout);
        assert_eq!(latest.receipts.len(), 2);
        assert!(f
            .client
            .local_analytics(42, q, None)
            .await
            .unwrap()
            .access
            .is_none());
        assert_eq!(
            f.client.local_post_feed(None, 1).await.unwrap().total,
            Some(0)
        );
        assert!(f.plan.lock().unwrap().polls.is_empty());
    })
    .await
    .unwrap();
    last.send(owned(19, None)).unwrap();
    let (fresh, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    assert!(p::GetOwnedPacksRequest::decode(&*fresh.payload)
        .unwrap()
        .cursor
        .is_none());
    f.plan.lock().unwrap().hold_account = None;
    release.send(answer(&fresh).unwrap()).unwrap();
    ready(&f).await;
    let library = f
        .client
        .local_sticker_packs(Owned, All, None, 20)
        .await
        .unwrap();
    assert_eq!(
        library.packs.iter().map(|p| p.id).collect::<Vec<_>>(),
        [30, 20]
    );
    f.stop().await;
}

#[tokio::test]
async fn competing_live_pack_change_cannot_publish_a_held_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held");
    let mut f = fixture(path.to_str().unwrap(), Some(rpc::GET_OWNED_PACKS)).await;
    let (first, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    release.send(answer(&first).unwrap()).unwrap();
    let (_, last) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    let g = f.client.session_generation().unwrap();
    let epoch = g.sticker_catalog.load(Ordering::SeqCst);
    f.host
        .host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.StickerPackChanged".into(),
                value: p::StickerPackChanged {
                    pack_id: 30,
                    pack_revision: Some(9),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(WAIT, async {
        while g.sticker_catalog.load(Ordering::SeqCst) == epoch {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    last.send(owned(19, None)).unwrap();
    let (fresh, release) = held(&mut f, rpc::GET_OWNED_PACKS).await;
    assert!(p::GetOwnedPacksRequest::decode(&*fresh.payload)
        .unwrap()
        .cursor
        .is_none());
    assert_eq!(
        f.client
            .local_sticker_packs(Owned, All, None, 1)
            .await
            .unwrap()
            .coverage,
        LocalCoverage::Unknown
    );
    f.plan.lock().unwrap().hold_account = None;
    release.send(answer(&fresh).unwrap()).unwrap();
    ready(&f).await;
    assert_eq!(
        f.client
            .local_sticker_packs(Owned, Sticker, None, 1)
            .await
            .unwrap()
            .packs[0]
            .id,
        20
    );
    f.stop().await;
}

fn published(id: i64) -> p::StickerPackPreview {
    p::StickerPackPreview {
        owner_id: 71,
        kind: 1,
        published: true,
        sticker_count: 1,
        ..preview(id)
    }
}

fn detail(id: i64) -> p::StickerPackDetail {
    let v = published(id);
    p::StickerPackDetail {
        id,
        owner_id: v.owner_id,
        kind: v.kind,
        name: v.name,
        short_name: v.short_name,
        published: true,
        pack_revision: v.pack_revision,
        sticker_count: 1,
        is_installed: false,
        stickers: vec![super::super::stickers_tests::view(8, 1)],
    }
}

#[tokio::test]
async fn short_name_and_id_require_the_same_checked_detail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("named");
    let mut f = fixture(path.to_str().unwrap(), None).await;
    ready(&f).await;
    let client = f.client.clone();
    assert!(client.local_sticker_pack(44).await.unwrap().pack.is_none());
    assert!(client
        .request_sticker_pack_by_short_name("a".into())
        .await
        .is_err());
    assert_eq!(attempts(&f, rpc::GET_PACK_BY_SHORT_NAME), 0);
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_PACK_BY_SHORT_NAME);
    for id in [44, 45] {
        let (result, ()) = tokio::join!(
            client.request_sticker_pack_by_short_name("Draft_44".into()),
            async {
                let (request, release) = held(&mut f, rpc::GET_PACK_BY_SHORT_NAME).await;
                assert_eq!(
                    request.payload,
                    p::GetPackByShortNameRequest {
                        short_name: "Draft_44".into()
                    }
                    .encode_to_vec()
                );
                release
                    .send(
                        p::GetPackByShortNameResponse {
                            pack: Some(p::StickerPackDetail {
                                short_name: "draft_44".into(),
                                ..detail(id)
                            }),
                        }
                        .encode_to_vec(),
                    )
                    .unwrap();
            }
        );
        let row = result.unwrap().pack.unwrap();
        assert_eq!(row.id, id);
        assert_eq!(row.stickers[0].version, 1);
        assert_eq!(client.local_sticker_pack(id).await.unwrap().pack, Some(row));
    }
    assert!(client.local_sticker_pack(44).await.unwrap().pack.is_none());
    let (result, ()) = tokio::join!(
        client.request_sticker_pack_by_short_name("draft_45".into()),
        async {
            let (_, release) = held(&mut f, rpc::GET_PACK_BY_SHORT_NAME).await;
            release
                .send(
                    p::GetPackByShortNameResponse {
                        pack: Some(detail(99)),
                    }
                    .encode_to_vec(),
                )
                .unwrap();
        }
    );
    assert!(result.is_err());
    assert!(client.local_sticker_pack(99).await.unwrap().pack.is_none());
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_PACK);
    let (result, ()) = tokio::join!(client.request_sticker_pack(45), async {
        let (request, release) = held(&mut f, rpc::GET_PACK).await;
        assert_eq!(
            request.payload,
            p::GetPackRequest { pack_id: 45 }.encode_to_vec()
        );
        release
            .send(
                p::GetPackResponse {
                    pack: Some(detail(45)),
                }
                .encode_to_vec(),
            )
            .unwrap();
    });
    // The same revision cannot rename or change the already committed membership.
    assert!(result.is_err());
    assert_eq!(
        client
            .local_sticker_pack(45)
            .await
            .unwrap()
            .pack
            .unwrap()
            .short_name,
        "draft_44"
    );
    f.stop().await;
}

#[tokio::test]
async fn interrupted_create_consults_current_owner_without_replaying_or_following_a_reused_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("draft");
    let mut f = fixture(path.to_str().unwrap(), Some(rpc::CREATE_PACK)).await;
    ready(&f).await;
    let client = f.client.clone();
    let mut create = Box::pin(client.create_sticker_pack(
        crate::chats::StickerPackKind::Sticker,
        "Waves".into(),
        "waves".into(),
    ));
    let (request, late) = tokio::select! {
        result = &mut create => panic!("unexpected create result {result:?}"),
        held = held(&mut f, rpc::CREATE_PACK) => held,
    };
    assert_eq!(
        p::CreatePackRequest::decode(&*request.payload).unwrap(),
        p::CreatePackRequest {
            kind: 1,
            name: "Waves".into(),
            short_name: "waves".into()
        }
    );
    drop(create);
    let draft = p::StickerPackDetail {
        id: 12,
        owner_id: 42,
        kind: 1,
        name: "Waves".into(),
        short_name: "waves".into(),
        pack_revision: 1,
        ..Default::default()
    };
    let _ = late.send(
        p::CreatePackResponse {
            pack: Some(draft.clone()),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    // Let the interrupted writer's independent catalog sweep finish before
    // holding the explicit detail requests.
    let generation = client.session_generation().unwrap();
    timeout(WAIT, async {
        while generation.sticker_work_pending() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(client.local_sticker_pack(12).await.unwrap().pack.is_none());

    // A name can identify a current disclosure, not the outcome of the lost call.
    for current in [
        draft.clone(),
        p::StickerPackDetail {
            short_name: "waves".into(),
            ..detail(13)
        },
    ] {
        f.plan.lock().unwrap().hold_account = Some(rpc::GET_PACK_BY_SHORT_NAME);
        let (result, ()) = tokio::join!(
            client.request_sticker_pack_by_short_name("waves".into()),
            async {
                let (_, reply) = held(&mut f, rpc::GET_PACK_BY_SHORT_NAME).await;
                reply
                    .send(
                        p::GetPackByShortNameResponse {
                            pack: Some(current.clone()),
                        }
                        .encode_to_vec(),
                    )
                    .unwrap();
            }
        );
        let row = result.unwrap().pack.unwrap();
        assert_eq!(
            (row.id, row.owner_id, row.published),
            (current.id, current.owner_id, current.published)
        );
        assert_eq!(
            client.local_sticker_pack(row.id).await.unwrap().pack,
            Some(row)
        );
        if current.owner_id == 42 {
            f.plan.lock().unwrap().hold_account = Some(rpc::GET_PACK);
            let (renamed, ()) = tokio::join!(client.request_sticker_pack(12), async {
                let (request, reply) = held(&mut f, rpc::GET_PACK).await;
                assert_eq!(
                    request.payload,
                    p::GetPackRequest { pack_id: 12 }.encode_to_vec()
                );
                reply
                    .send(
                        p::GetPackResponse {
                            pack: Some(p::StickerPackDetail {
                                short_name: "breakers".into(),
                                pack_revision: 2,
                                ..draft.clone()
                            }),
                        }
                        .encode_to_vec(),
                    )
                    .unwrap();
            });
            assert_eq!(renamed.unwrap().pack.unwrap().short_name, "breakers");
        }
    }
    let original = client.local_sticker_pack(12).await.unwrap().pack.unwrap();
    assert_eq!(
        (
            original.owner_id,
            original.pack_revision,
            original.short_name.as_str()
        ),
        (42, 2, "breakers")
    );
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_PACK);
    let (withdrawn, ()) = tokio::join!(client.request_sticker_pack(12), async {
        let (_, reply) = held(&mut f, rpc::GET_PACK).await;
        reply
            .0
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::NotFound as i32,
                ..Default::default()
            }))
            .unwrap();
    });
    assert!(withdrawn.unwrap().pack.is_none());
    assert!(client.local_sticker_pack(12).await.unwrap().pack.is_none());
    assert_eq!(
        client
            .local_sticker_pack(13)
            .await
            .unwrap()
            .pack
            .unwrap()
            .owner_id,
        71
    );
    assert_eq!(attempts(&f, rpc::CREATE_PACK), 1);
    assert_eq!(attempts(&f, rpc::UPDATE_PACK), 0);
    f.stop().await;
}

fn ranking(ids: &[i64], total_count: i32) -> Vec<u8> {
    p::SearchPacksResponse {
        packs: ids.iter().copied().map(published).collect(),
        total_count,
    }
    .encode_to_vec()
}

#[tokio::test]
async fn published_search_requires_intent_and_preserves_a_single_ranking() {
    use crate::chats::StickerSearchScope::{Library, Published};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranked");
    let mut f = fixture(path.to_str().unwrap(), Some(rpc::SEARCH_PACKS)).await;
    ready(&f).await;
    let client = f.client.clone();
    let read = |query: &str, scope, cursor| {
        client.search_local_sticker_packs(query.into(), scope, Sticker, cursor, 1)
    };
    let local = read("dRaWiNg", Library, None).await.unwrap();
    assert_eq!(local.packs[0].id, 17);
    assert_eq!(
        read("water", Published, None).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert!(client
        .request_sticker_pack_search(" ".into(), Sticker)
        .await
        .is_err());
    assert_eq!(attempts(&f, rpc::SEARCH_PACKS), 0);
    for (tail, total, success) in [(18, 2, false), (19, 3, false), (19, 2, true)] {
        let (result, ()) = tokio::join!(
            client.request_sticker_pack_search("water".into(), Sticker),
            async {
                for (offset, reply) in [(0, ranking(&[18], 2)), (1, ranking(&[tail], total))] {
                    let (request, release) = held(&mut f, rpc::SEARCH_PACKS).await;
                    assert_eq!(
                        request.payload,
                        p::SearchPacksRequest {
                            query: "water".into(),
                            kind: 1,
                            offset,
                            limit: 50
                        }
                        .encode_to_vec()
                    );
                    release.send(reply).unwrap();
                }
            }
        );
        assert_eq!(result.is_ok(), success);
        if !success {
            assert_eq!(
                read("water", Published, None).await.unwrap().coverage,
                LocalCoverage::Unknown
            );
        }
    }
    let page = read("water", Published, None).await.unwrap();
    assert_eq!(page.packs[0].id, 18);
    let cursor = page.next.unwrap();
    assert!(read("other", Published, Some(cursor.clone()))
        .await
        .is_err());
    assert!(read("water", Library, Some(cursor.clone())).await.is_err());
    assert_eq!(
        read("water", Published, Some(cursor)).await.unwrap().packs[0].id,
        19
    );
    assert_eq!(attempts(&f, rpc::SEARCH_PACKS), 6);
    let mut dropped = Box::pin(client.request_sticker_pack_search("other".into(), Sticker));
    let (_, held) = tokio::select! {
        _ = &mut dropped => panic!("unexpected search completion"),
        response = held(&mut f, rpc::SEARCH_PACKS) => response,
    };
    drop(dropped);
    held.send(ranking(&[22], 1)).unwrap();
    // A subsequent request is serialized behind the dropped one.
    f.plan.lock().unwrap().hold_account = None;
    client.request_sticker_pack(20).await.unwrap();
    assert_eq!(
        read("other", Published, None).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert_eq!(
        read("water", Published, None).await.unwrap().packs[0].id,
        18
    );
    f.stop().await;
}

#[tokio::test]
async fn exact_owned_asset_never_uses_a_head_or_another_viewers_disclosure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("asset");
    let mut f = fixture(path.to_str().unwrap(), Some(rpc::GET_STICKER_ASSETS)).await;
    ready(&f).await;
    let client = f.client.clone();
    let item = |owner_id, asset_version| p::StickerView {
        owner_id,
        asset_version,
        representation_revision: Some(u64::MAX),
        ..super::super::stickers_tests::view(50, 1)
    };
    for (version, response, valid, head, pin) in [
        (None, Some(item(42, 4)), true, Some(4), None),
        (Some(3), Some(item(42, 4)), false, Some(4), None),
        (Some(3), Some(item(42, 3)), true, Some(4), Some(3)),
        (None, Some(item(42, 5)), true, Some(5), Some(3)),
        (None, None, true, None, Some(3)),
        (None, Some(item(42, 5)), true, Some(5), Some(3)),
        (Some(3), None, true, Some(5), None),
    ] {
        let (result, ()) = tokio::join!(client.request_owned_sticker(50, version), async {
            let (request, release) = held(&mut f, rpc::GET_STICKER_ASSETS).await;
            let selector = p::GetStickerAssetsRequest::decode(&*request.payload).unwrap();
            assert!(selector.message_reference.is_none());
            if let Some(asset_version) = version {
                assert_eq!(
                    selector.references,
                    [p::AssetReference {
                        asset_id: 50,
                        asset_version
                    }]
                );
                assert!(selector.asset_ids.is_empty());
            } else {
                assert!(selector.references.is_empty());
                assert_eq!(selector.asset_ids, [50]);
            }
            release
                .send(
                    p::GetStickerAssetsResponse {
                        assets: response.clone().into_iter().collect(),
                    }
                    .encode_to_vec(),
                )
                .unwrap();
        });
        assert_eq!(result.is_ok(), valid);
        let stored = client.local_owned_sticker(50, version).await.unwrap();
        if valid {
            assert_eq!(stored.asset, result.unwrap().asset);
            assert_eq!(
                stored.asset.as_ref().map(|s| s.version),
                response.map(|r| r.asset_version)
            );
        } else {
            assert!(stored.asset.is_none());
        }
        for (selector, expected) in [(None, head), (Some(3), pin)] {
            assert_eq!(
                client
                    .local_owned_sticker(50, selector)
                    .await
                    .unwrap()
                    .asset
                    .map(|s| s.version),
                expected
            );
        }
    }
    let (result, ()) = tokio::join!(client.request_owned_sticker(51, None), async {
        let (_, release) = held(&mut f, rpc::GET_STICKER_ASSETS).await;
        release
            .send(
                p::GetStickerAssetsResponse {
                    assets: vec![p::StickerView {
                        id: 51,
                        ..item(71, 1)
                    }],
                }
                .encode_to_vec(),
            )
            .unwrap();
    });
    assert!(result.unwrap().asset.is_none());
    assert_eq!(attempts(&f, rpc::GET_STICKER_ASSETS), 8);
    f.stop().await;
}
