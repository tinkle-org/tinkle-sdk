use super::*;
use crate::chats::{Chat, ChatRevisionSubscription, LocalBoostContributors};
use methods::boostsservice::{GET_BOOST_STATUS, GET_USER_BOOSTS, LIST_BOOSTS};

const TOKEN: &str = "opaque+/=next";

async fn groups(ids: &[i64]) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    for &id in ids {
        seed_group(&db, id);
    }
    connect(db).await
}

fn group(id: i64) -> p::RoomQueryTarget {
    p::RoomQueryTarget {
        room: Some(p::room_query_target::Room::ChatId(id)),
    }
}

fn list(token: &str) -> p::ListBoostsRequest {
    p::ListBoostsRequest {
        target: Some(group(7)),
        page_size: 25,
        page_token: token.into(),
    }
}

fn subject(room: i64, user_id: i64) -> p::GetUserBoostsRequest {
    p::GetUserBoostsRequest {
        target: Some(group(room)),
        user_id,
    }
}

fn page(revision: u64, user_ids: Vec<i64>, next: &str) -> p::ListBoostsResponse {
    p::ListBoostsResponse {
        revision,
        user_ids,
        next_page_token: next.into(),
    }
}

async fn first_page(chat: &Chat, calls: &mut Calls) -> LocalBoostContributors {
    let mut call = Box::pin(chat.request_boost_contributors(false, None));
    reply(
        held(calls, &mut call, LIST_BOOSTS, list("")).await,
        page(9, (101..=125).collect(), TOKEN),
    );
    timeout(WAIT, call).await.unwrap().unwrap();
    let first = chat.local_boost_contributors(false).await.unwrap();
    assert_eq!(first.room_revision, Some(9));
    assert_eq!(first.user_ids, (101..=125).collect::<Vec<_>>());
    assert!(first.has_more);
    assert!(first.page_basis.is_some_and(|basis| basis > 0));
    first
}

async fn answer_lookup(
    chat: &Chat,
    calls: &mut Calls,
    request: p::GetUserBoostsRequest,
    revision: u64,
    boosting: bool,
) -> LocalBoostContributors {
    let mut call = Box::pin(chat.request_boost_lookup(false, request.user_id));
    reply(
        held(calls, &mut call, GET_USER_BOOSTS, request).await,
        p::GetUserBoostsResponse { revision, boosting },
    );
    timeout(WAIT, call).await.unwrap().unwrap();
    let local = chat.local_boost_contributors(false).await.unwrap();
    assert_eq!(local.room_revision, Some(revision));
    assert_eq!(
        (local.user_id, local.boosting),
        (Some(request.user_id), Some(boosting))
    );
    local
}

fn unknown(local: &LocalBoostContributors) {
    assert_eq!(local.room_revision, None);
    assert_eq!(local.page_basis, None);
    assert!(local.user_ids.is_empty());
    assert!(!local.has_more);
    assert_eq!((local.user_id, local.boosting), (None, None));
}

async fn observed(changes: &ChatRevisionSubscription) -> i64 {
    timeout(WAIT, changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .revision
}

async fn rejected_locally(calls: &mut Calls, work: impl Future<Output = Result<(), TinkleError>>) {
    let error = tokio::select! {
        result = timeout(WAIT, work) => result.unwrap().unwrap_err(),
        _ = calls.recv() => panic!("invalid selector reached the server"),
    };
    assert!(matches!(
        error,
        TinkleError::Configuration(_) | TinkleError::CursorStore(_) | TinkleError::Sync(_)
    ));
    assert!(calls.is_empty());
}

#[tokio::test]
async fn explicit_pages_use_the_exact_token_and_retire_the_previous_basis() {
    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = observed(&changes).await;
    let local = chat.local_boost_contributors(false).await.unwrap();
    unknown(&local);
    assert_eq!(local.revision, initial);
    rejected_locally(&mut calls, chat.request_boost_contributors(true, None)).await;
    rejected_locally(&mut calls, chat.request_boost_lookup(true, 101)).await;
    rejected_locally(&mut calls, chat.request_boost_lookup(false, 0)).await;
    rejected_locally(&mut calls, chat.request_boost_contributors(false, Some(0))).await;

    timeout(WAIT, async {
        let first = first_page(&chat, &mut calls).await;
        assert_eq!(observed(&changes).await, first.revision);
        assert_eq!((first.user_id, first.boosting), (None, None));
        unknown(&chat.local_boost_contributors(true).await.unwrap());
        assert!(calls.is_empty());
        // Reject a positive but unrelated selector while the real token is still usable.
        let wrong = if first.page_basis == Some(1) { 2 } else { 1 };
        rejected_locally(
            &mut calls,
            chat.request_boost_contributors(false, Some(wrong)),
        )
        .await;
        let mut next = Box::pin(chat.request_boost_contributors(false, first.page_basis));
        reply(
            held(&mut calls, &mut next, LIST_BOOSTS, list(TOKEN)).await,
            page(9, vec![126, i64::MAX], ""),
        );
        next.await.unwrap();
        let last = chat.local_boost_contributors(false).await.unwrap();
        assert_eq!(observed(&changes).await, last.revision);
        assert_eq!(last.room_revision, Some(9));
        assert_eq!(last.user_ids, [126, i64::MAX]);
        assert!(!last.has_more);
        assert!(last.page_basis.is_some());
        assert_ne!(first.page_basis, last.page_basis);
        for basis in [first.page_basis, last.page_basis] {
            rejected_locally(&mut calls, chat.request_boost_contributors(false, basis)).await;
        }
        assert_eq!(chat.local_boost_contributors(false).await.unwrap(), last);
    })
    .await
    .unwrap();
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn empty_page_and_negative_lookup_are_known_until_a_newer_lookup_retires_the_page() {
    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let mut call = Box::pin(chat.request_boost_contributors(false, None));
    reply(
        held(&mut calls, &mut call, LIST_BOOSTS, list("")).await,
        page(8, vec![], ""),
    );
    timeout(WAIT, call).await.unwrap().unwrap();
    let empty = chat.local_boost_contributors(false).await.unwrap();
    assert_eq!(empty.room_revision, Some(8));
    assert!(empty.page_basis.is_some());
    assert!(empty.user_ids.is_empty() && !empty.has_more);
    assert_eq!((empty.user_id, empty.boosting), (None, None));
    let negative = answer_lookup(&chat, &mut calls, subject(7, 101), 8, false).await;
    assert_eq!(negative.page_basis, empty.page_basis);
    let first = first_page(&chat, &mut calls).await;
    assert_eq!((first.user_id, first.boosting), (None, None));
    let newer = answer_lookup(&chat, &mut calls, subject(7, i64::MAX), u64::MAX, true).await;
    assert_eq!(newer.page_basis, None);
    assert!(newer.user_ids.is_empty() && !newer.has_more);
    rejected_locally(
        &mut calls,
        chat.request_boost_contributors(false, first.page_basis),
    )
    .await;
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn overlap_revision_drift_and_stale_continuation_errors_withdraw_without_restart() {
    for outcome in [
        Outcome::Payload(page(9, vec![125, 126], "").encode_to_vec()),
        Outcome::Payload(page(10, vec![126], "").encode_to_vec()),
        Outcome::Error(RpcError {
            code: ErrorCode::FailedPrecondition as i32,
            message: "expired".into(),
        }),
    ] {
        let (c, host, mut calls) = groups(&[7]).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let first = first_page(&chat, &mut calls).await;
        let changes = c.subscribe_chat_revisions(42).await.unwrap();
        assert_eq!(observed(&changes).await, first.revision);
        let mut next = Box::pin(chat.request_boost_contributors(false, first.page_basis));
        let stale = matches!(outcome, Outcome::Error(_));
        held(&mut calls, &mut next, LIST_BOOSTS, list(TOKEN))
            .await
            .send(outcome)
            .unwrap();
        let error = timeout(WAIT, next).await.unwrap().unwrap_err();
        if stale {
            assert_eq!(error.code(), ErrorCode::FailedPrecondition);
        }
        let withdrawn = observed(&changes).await;
        assert_ne!(withdrawn, first.revision);
        unknown(&chat.local_boost_contributors(false).await.unwrap());
        rejected_locally(
            &mut calls,
            chat.request_boost_contributors(false, first.page_basis),
        )
        .await;
        changes.stop();
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn socket_permission_hint_withdraws_before_a_held_reply_and_spares_the_other_room() {
    let (c, host, mut calls) = groups(&[7, 8]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let other = c.chat(ChatId::Room(8)).unwrap();
    let first = first_page(&chat, &mut calls).await;
    answer_lookup(&other, &mut calls, subject(8, 101), 3, false).await;
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    observed(&changes).await;
    let mut next = Box::pin(chat.request_boost_contributors(false, first.page_basis));
    let late = held(&mut calls, &mut next, LIST_BOOSTS, list(TOKEN)).await;
    let hint = p::ChatMemberPermissionsChanged {
        chat_id: 7,
        user_id: 42,
    };
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ChatMemberPermissionsChanged".into(),
                value: hint.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    observed(&changes).await;
    unknown(&chat.local_boost_contributors(false).await.unwrap());
    let _ = late.send(Outcome::Payload(page(9, vec![126], "").encode_to_vec()));
    assert!(matches!(
        timeout(WAIT, next).await.unwrap(),
        Err(TinkleError::Sync(_))
    ));
    unknown(&chat.local_boost_contributors(false).await.unwrap());
    let kept = other.local_boost_contributors(false).await.unwrap();
    assert_eq!(kept.room_revision, Some(3));
    assert_eq!((kept.user_id, kept.boosting), (Some(101), Some(false)));
    assert!(calls.is_empty());
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn management_denial_fences_a_held_local_read_but_preserves_room_status() {
    use crate::chats::snapshots::tests::HOLD;
    use tokio::sync::Notify;

    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    observed(&changes).await;
    let socket = c.session_generation().unwrap();
    let reader = c.for_session_generation(socket.clone());
    timeout(WAIT, async {
        // Obtain an independent member-level grant, then stop polling the status reader.
        let mut status = Box::pin(reader.boost_status_loop(&socket, 42));
        let (req, tx) = tokio::select! {
            _ = &mut status => panic!("status reader retired"),
            req = calls.recv() => req.unwrap(),
        };
        assert_eq!(req.method, GET_BOOST_STATUS);
        assert_eq!(
            req.payload,
            p::GetBoostStatusRequest {
                target: Some(group(7))
            }
            .encode_to_vec()
        );
        reply(
            tx,
            p::GetBoostStatusResponse {
                revision: 9,
                active_boost_count: 26,
                shared_pin_limit: 8,
            },
        );
        tokio::select! {
            _ = status => panic!("status reader retired"),
            change = changes.next() => change.unwrap().unwrap(),
        };
        let before = chat.local_boost_status(false).await.unwrap();
        assert_eq!(before.active_boost_count, Some(26));
        first_page(&chat, &mut calls).await;
        changes.next().await.unwrap().unwrap();
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), chat.local_boost_contributors(false));
        let denial = async {
            gates.0.notified().await;
            let mut call = Box::pin(chat.request_boost_lookup(false, 101));
            held(&mut calls, &mut call, GET_USER_BOOSTS, subject(7, 101))
                .await
                .send(Outcome::Error(RpcError {
                    code: ErrorCode::NotFound as i32,
                    message: "withheld".into(),
                }))
                .unwrap();
            assert_eq!(call.await.unwrap_err().code(), ErrorCode::NotFound);
            let revision = observed(&changes).await;
            gates.1.notify_one();
            revision
        };
        let (late, revision) = tokio::join!(read, denial);
        assert!(matches!(late, Err(TinkleError::Sync(_))));
        unknown(&chat.local_boost_contributors(false).await.unwrap());
        let after = chat.local_boost_status(false).await.unwrap();
        assert_eq!(after, crate::chats::LocalBoostStatus { revision, ..before });
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn dropped_request_cannot_publish_a_late_page_or_block_an_explicit_retry() {
    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let first = first_page(&chat, &mut calls).await;
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(observed(&changes).await, first.revision);
    let mut pending = Box::pin(chat.request_boost_contributors(false, first.page_basis));
    let late = held(&mut calls, &mut pending, LIST_BOOSTS, list(TOKEN)).await;
    rejected_locally(&mut calls, chat.request_boost_lookup(false, 101)).await;
    drop(pending);
    observed(&changes).await;
    let _ = late.send(Outcome::Payload(page(9, vec![126], "").encode_to_vec()));
    unknown(&chat.local_boost_contributors(false).await.unwrap());
    let current = first_page(&chat, &mut calls).await;
    assert_eq!(observed(&changes).await, current.revision);
    assert_ne!(current.page_basis, first.page_basis);
    rejected_locally(
        &mut calls,
        chat.request_boost_contributors(false, first.page_basis),
    )
    .await;
    assert!(calls.is_empty());
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn contributor_delivery_rechecks_the_live_floor_even_before_sqlite_changes() {
    use crate::chats::snapshots::tests::HOLD;
    use tokio::sync::Notify;

    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    first_page(&chat, &mut calls).await;
    let g = c.session_generation().unwrap();
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let read = HOLD.scope(gates.clone(), chat.local_boost_contributors(false));
    let advance = async {
        gates.0.notified().await;
        g.activity
            .check_boost_revision(tinkle_sdk_storage::boosts::Room::Group(7), 10, true)
            .unwrap();
        gates.1.notify_one();
    };
    let (late, ()) = timeout(WAIT, async { tokio::join!(read, advance) })
        .await
        .unwrap();
    assert!(matches!(late, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn advancing_the_room_during_initialization_never_dispatches_a_retired_token() {
    let (c, host, mut calls) = groups(&[7]).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let first = first_page(&chat, &mut calls).await;
    let changes = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(observed(&changes).await, first.revision);
    let g = c.session_generation().unwrap();
    let room = tinkle_sdk_storage::boosts::Room::Group(7);
    let pending = c.during_initialization_wait(
        chat.request_boost_contributors(false, first.page_basis),
        || g.activity.check_boost_revision(room, 10, true).unwrap(),
    );
    rejected_locally(&mut calls, pending).await;
    assert!(observed(&changes).await > first.revision);
    unknown(&chat.local_boost_contributors(false).await.unwrap());
    changes.stop();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn recipient_access_change_and_revision_hint_fence_direct_disclosure() {
    let (c, host, mut calls) = groups(&[7]).await;
    let g = c.session_generation().unwrap();
    let api = c.boosts();
    let mut pending = Box::pin(api.list_boosts(list("")));
    let tx = held(&mut calls, &mut pending, LIST_BOOSTS, list("")).await;
    g.activity.withdraw(&[p::Update {
        change: Some(p::update::Change::ChatMemberPermissionsChanged(
            p::ChatMemberPermissionsChanged {
                chat_id: 7,
                user_id: 42,
            },
        )),
    }]);
    reply(tx, page(9, vec![101], ""));
    assert!(matches!(pending.await, Err(TinkleError::Sync(_))));
    g.activity.withdraw(&[p::Update {
        change: Some(p::update::Change::BoostStatusChanged(
            p::BoostStatusChanged {
                target: Some(group(7)),
                revision: 10,
            },
        )),
    }]);
    let mut query = Box::pin(api.get_user_boosts(subject(7, 101)));
    reply(
        held(&mut calls, &mut query, GET_USER_BOOSTS, subject(7, 101)).await,
        p::GetUserBoostsResponse {
            revision: 9,
            boosting: true,
        },
    );
    assert!(matches!(query.await, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_management_reads_respect_denial_and_newer_room_evidence() {
    for denied in [true, false] {
        let (c, host, mut calls) = groups(&[7]).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let first = first_page(&chat, &mut calls).await;
        let changes = c.subscribe_chat_revisions(42).await.unwrap();
        observed(&changes).await;
        let mut pending = Box::pin(c.call_raw(LIST_BOOSTS, list("").encode_to_vec(), 3000));
        let late = held(&mut calls, &mut pending, LIST_BOOSTS, list("")).await;
        let api = c.boosts();
        let mut query = Box::pin(api.get_user_boosts(subject(7, 101)));
        let tx = held(&mut calls, &mut query, GET_USER_BOOSTS, subject(7, 101)).await;
        if denied {
            tx.send(Outcome::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: "withheld".into(),
            }))
            .unwrap();
            assert_eq!(query.await.unwrap_err().code(), ErrorCode::NotFound);
        } else {
            reply(
                tx,
                p::GetUserBoostsResponse {
                    revision: 10,
                    boosting: false,
                },
            );
            assert_eq!(query.await.unwrap().revision, 10);
        }
        assert!(observed(&changes).await > first.revision);
        unknown(&chat.local_boost_contributors(false).await.unwrap());
        reply(late, page(9, vec![101], ""));
        assert!(matches!(pending.await, Err(TinkleError::Sync(_))));
        rejected_locally(
            &mut calls,
            chat.request_boost_contributors(false, first.page_basis),
        )
        .await;
        changes.stop();
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn contributor_lookup_cannot_cross_same_owner_replacement_or_cache_wipe() {
    for wipe in [false, true] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed_group(&db, 7);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        first_page(&chat, &mut calls).await;
        let mut query = Box::pin(chat.request_boost_lookup(false, 101));
        let late = held(&mut calls, &mut query, GET_USER_BOOSTS, subject(7, 101)).await;
        if wipe {
            db.clear_principal(OWNER).unwrap();
            seed_group(&db, 7);
        } else {
            c.replace_trust_source(source()).await.unwrap();
        }
        let _ = late.send(Outcome::Payload(
            p::GetUserBoostsResponse {
                revision: 9,
                boosting: true,
            }
            .encode_to_vec(),
        ));
        assert!(timeout(WAIT, query).await.unwrap().is_err());
        if let Ok(snapshot) = chat.local_boost_contributors(false).await {
            unknown(&snapshot);
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn channel_lookup_needs_no_slot_or_page_and_cannot_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed_group(&db, 7);
    db.upsert_chat(
        OWNER,
        &tinkle_sdk_storage::ChatRow {
            chat_id: 7,
            proto: p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Channel as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        },
    )
    .unwrap();
    let (c, host, mut calls) = connect(db).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    rejected_locally(&mut calls, chat.request_boost_lookup(false, 51)).await;
    let mut query = Box::pin(chat.request_boost_lookup(true, 51));
    let subject = p::GetUserBoostsRequest {
        user_id: 51,
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChannelId(7)),
        }),
    };
    reply(
        held(&mut calls, &mut query, GET_USER_BOOSTS, subject).await,
        p::GetUserBoostsResponse {
            revision: u64::MAX,
            boosting: true,
        },
    );
    timeout(WAIT, query).await.unwrap().unwrap();
    let local = chat.local_boost_contributors(true).await.unwrap();
    assert_eq!(local.page_basis, None);
    assert_eq!(local.room_revision, Some(u64::MAX));
    assert_eq!((local.user_id, local.boosting), (Some(51), Some(true)));
    unknown(&chat.local_boost_contributors(false).await.unwrap());
    assert!(calls.is_empty());
    drop(chat);
    c.close().await;
    host.close().await;
    let (c, host, calls) = connect(open()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    unknown(&chat.local_boost_contributors(true).await.unwrap());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}
