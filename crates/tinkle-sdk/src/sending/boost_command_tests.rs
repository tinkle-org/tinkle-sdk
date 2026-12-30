use super::*;
use p::{apply_boosts_request::Assignment, room_query_target::Room};
use tinkle_sdk_schema::methods::boostsservice as b;

const GROUP: p::RoomQueryTarget = p::RoomQueryTarget {
    room: Some(Room::ChatId(17)),
};
const CHANNEL: p::RoomQueryTarget = p::RoomQueryTarget {
    room: Some(Room::ChannelId(17)),
};

fn apply(target: Option<p::RoomQueryTarget>) -> p::ApplyBoostsRequest {
    p::ApplyBoostsRequest {
        request_id: "77777777-7777-4777-8777-777777777777".into(),
        expected_revision: 8,
        assignment: Some(target.map_or(Assignment::Release(()), Assignment::Target)),
    }
}

fn slot(target: Option<p::RoomQueryTarget>) -> p::BoostSlot {
    p::BoostSlot {
        target,
        expires_at: 4_102_444_800,
    }
}

fn receipt(revision: u64, slot: Option<p::BoostSlot>) -> p::ApplyBoostsResponse {
    p::ApplyBoostsResponse {
        accepted_revision: 9,
        my_boosts: Some(p::MyBoosts { revision, slot }),
        updates: vec![],
        #[cfg(tinkle_boost_rejection)]
        stale_first_execution: None,
    }
}

#[tokio::test]
async fn boost_configuration_checks_the_non_stacking_allowance() {
    let (client, host, mut calls) = connected(None).await;
    for extra_shared_pins in [0, 1, 5, 6] {
        let reply = p::GetBoostConfigurationResponse { extra_shared_pins }.encode_to_vec();
        let result = exchange(
            &mut calls,
            b::GET_BOOST_CONFIGURATION,
            &[],
            reply.clone(),
            async {
                Ok(client
                    .boosts()
                    .get_boost_configuration(p::GetBoostConfigurationRequest {})
                    .await?
                    .encode_to_vec())
            },
        )
        .await;
        if matches!(extra_shared_pins, 1 | 5) {
            assert_eq!(result.unwrap(), reply);
        } else {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_contributor_pages_require_order_bounds_and_progress() {
    let (client, host, mut calls) = connected(None).await;
    let request = p::ListBoostsRequest {
        target: Some(GROUP),
        page_size: 2,
        page_token: "opaque".into(),
    };
    let page = |revision, user_ids, next: &str| {
        p::ListBoostsResponse {
            revision,
            user_ids,
            next_page_token: next.into(),
        }
        .encode_to_vec()
    };
    let read = || async {
        Ok(client
            .boosts()
            .list_boosts(request.clone())
            .await?
            .encode_to_vec())
    };
    let bytes = request.encode_to_vec();
    for reply in [
        page(0, vec![], ""),
        page(1, vec![0], ""),
        page(1, vec![8, 7], ""),
        page(1, vec![7, 7], ""),
        page(1, vec![7, 8, 9], ""),
        page(1, vec![7], "opaque"),
        page(
            1,
            vec![7],
            &"a".repeat(tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT),
        ),
    ] {
        assert!(matches!(
            exchange(&mut calls, b::LIST_BOOSTS, &bytes, reply, read()).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for reply in [
        page(1, vec![], ""),
        page(u64::MAX, vec![7, i64::MAX], "next"),
    ] {
        let result = exchange(&mut calls, b::LIST_BOOSTS, &bytes, reply.clone(), read()).await;
        assert_eq!(result.unwrap(), reply);
    }
    for size in [0, 100] {
        let request = p::ListBoostsRequest {
            target: Some(CHANNEL),
            page_size: size,
            ..Default::default()
        }
        .encode_to_vec();
        let limit = if size == 0 { 50 } else { 100 };
        for n in [limit, limit + 1] {
            let reply = page(3, (1..=n).collect(), "");
            let result = exchange(
                &mut calls,
                b::LIST_BOOSTS,
                &request,
                reply.clone(),
                client.call_raw(b::LIST_BOOSTS, request.clone(), 3000),
            )
            .await;
            if n == limit {
                assert_eq!(result.unwrap(), reply);
            } else {
                assert!(matches!(result, Err(TinkleError::Codec(_))));
            }
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_lookup_distinguishes_negative_from_denial_and_malformed_data() {
    let (client, host, mut calls) = connected(None).await;
    let request = p::GetUserBoostsRequest {
        target: Some(CHANNEL),
        user_id: i64::MAX,
    };
    let bytes = request.encode_to_vec();
    let read = || async {
        Ok(client
            .boosts()
            .get_user_boosts(request)
            .await?
            .encode_to_vec())
    };
    for boosting in [false, true] {
        let reply = p::GetUserBoostsResponse {
            revision: u64::MAX,
            boosting,
        }
        .encode_to_vec();
        let result = exchange(
            &mut calls,
            b::GET_USER_BOOSTS,
            &bytes,
            reply.clone(),
            read(),
        )
        .await;
        assert_eq!(result.unwrap(), reply);
    }
    for bad in [vec![], vec![8, 1, 16, 2], vec![8, 1, 16, 1, 16, 0]] {
        assert!(matches!(
            exchange(&mut calls, b::GET_USER_BOOSTS, &bytes, bad, read()).await,
            Err(TinkleError::Codec(_))
        ));
    }
    let mut denied = Box::pin(read());
    let (sent, reply) = tokio::select! {
        _ = &mut denied => panic!("missing lookup"),
        received = tokio::time::timeout(WAIT,calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.payload, bytes);
    reply
        .send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::NotFound as i32,
            message: "private".into(),
        }))
        .unwrap();
    let err = denied.await.unwrap_err();
    assert_eq!(err.code(), crate::ErrorCode::NotFound);
    assert!(!err.to_string().contains("private"));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_contributor_reads_stop_on_access_changes_without_boost_hints() {
    let (client, host, mut calls) = connected(None).await;
    let request = p::GetUserBoostsRequest {
        target: Some(GROUP),
        user_id: 8,
    };
    let bytes = request.encode_to_vec();
    let read = || client.call_raw(b::GET_USER_BOOSTS, bytes.clone(), 3000);
    let answer = p::GetUserBoostsResponse {
        revision: 7,
        boosting: true,
    }
    .encode_to_vec();
    let target = Some(p::Target {
        kind: Some(p::target::Kind::ChatId(17)),
    });
    for change in [
        Change::ChatMemberPermissionsChanged(p::ChatMemberPermissionsChanged {
            chat_id: 17,
            user_id: 42,
        }),
        Change::ChatMembersChanged(p::ChatMembersChanged {
            chat_id: 17,
            user_ids: vec![],
        }),
        Change::ConversationAccessChanged(p::ConversationAccessChanged { target }),
        Change::DialogRemoved(p::DialogRemoved { target }),
        Change::ChatRemoved(p::ChatRemoved { chat_id: 17 }),
        Change::ChatSettingsChanged(p::ChatSettingsChanged { chat_id: 17 }),
        Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: 8,
            blocked: true,
        }),
        Change::PrivacyChanged(p::PrivacyChanged { kind: 1 }),
    ] {
        // A new, authorized lookup is independent of the previous refusal.
        exchange(
            &mut calls,
            b::GET_USER_BOOSTS,
            &bytes,
            answer.clone(),
            read(),
        )
        .await
        .unwrap();
        let mut lookup = Box::pin(read());
        let (sent, reply) = tokio::select! {
            _ = &mut lookup => panic!("missing lookup"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.payload, bytes);
        client
            .session_generation()
            .unwrap()
            .profile_hint(&[p::Update {
                change: Some(change),
            }]);
        reply.send(Outcome::Payload(answer.clone())).unwrap();
        assert!(matches!(lookup.await, Err(TinkleError::Sync(_))));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_assignment_fences_a_pending_contributor_page() {
    let (client, host, mut calls) = connected(None).await;
    let req = p::ListBoostsRequest {
        target: Some(GROUP),
        ..Default::default()
    };
    let boosts = client.boosts();
    // Complete the connection's first application call before holding a reply.
    let page = p::ListBoostsResponse {
        revision: 7,
        user_ids: vec![42],
        next_page_token: String::new(),
    }
    .encode_to_vec();
    exchange(
        &mut calls,
        b::LIST_BOOSTS,
        &req.encode_to_vec(),
        page.clone(),
        async { Ok(boosts.list_boosts(req.clone()).await?.encode_to_vec()) },
    )
    .await
    .unwrap();
    let mut prior = Box::pin(boosts.list_boosts(req.clone()));
    let (sent, held) = tokio::select! {
        _ = &mut prior => panic!("missing contributor page"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, b::LIST_BOOSTS);
    assert_eq!(sent.payload, req.encode_to_vec());
    let bytes = apply(Some(CHANNEL)).encode_to_vec();
    exchange(
        &mut calls,
        b::APPLY_BOOSTS,
        &bytes,
        receipt(9, Some(slot(Some(CHANNEL)))).encode_to_vec(),
        client.call_raw(b::APPLY_BOOSTS, bytes.clone(), 3000),
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(page)).unwrap();
    assert!(matches!(prior.await, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_receipt_distinguishes_acceptance_from_newer_inventory() {
    let (client, host, mut calls) = connected(None).await;
    for target in [Some(GROUP), Some(CHANNEL), None] {
        let req = apply(target);
        let bytes = req.encode_to_vec();
        let other = if target == Some(GROUP) {
            Some(CHANNEL)
        } else {
            Some(GROUP)
        };
        for reply in [
            receipt(9, Some(slot(target))),
            receipt(10, Some(slot(other))),
            receipt(u64::MAX, None),
        ] {
            let expected = reply.encode_to_vec();
            let mixed = wire::joined([
                sibling(
                    3,
                    Change::BoostStatusChanged(p::BoostStatusChanged {
                        target: other,
                        revision: u64::MAX,
                    }),
                ),
                expected.clone(),
                wire::message(3, [255]),
            ]);
            let output = exchange(&mut calls, b::APPLY_BOOSTS, &bytes, mixed, async {
                Ok(client
                    .boosts()
                    .apply_boosts(req.clone())
                    .await?
                    .encode_to_vec())
            })
            .await
            .unwrap();
            assert_eq!(output, expected);
        }
        for bad in [
            receipt(9, None).encode_to_vec(),
            receipt(9, Some(slot(other))).encode_to_vec(),
            receipt(8, Some(slot(target))).encode_to_vec(),
            receipt(10, Some(slot(Some(p::RoomQueryTarget { room: None })))).encode_to_vec(),
            receipt(9, Some(slot(target))).encode_to_vec().repeat(2),
        ] {
            assert!(matches!(
                exchange(
                    &mut calls,
                    b::APPLY_BOOSTS,
                    &bytes,
                    bad,
                    client.call_raw(b::APPLY_BOOSTS, bytes.clone(), 3000)
                )
                .await,
                Err(TinkleError::Codec(_))
            ));
        }
        let expired = receipt(
            10,
            Some(p::BoostSlot {
                expires_at: 1,
                target,
            }),
        )
        .encode_to_vec();
        assert!(matches!(
            exchange(
                &mut calls,
                b::APPLY_BOOSTS,
                &bytes,
                expired,
                client.call_raw(b::APPLY_BOOSTS, bytes.clone(), 3000)
            )
            .await,
            Err(TinkleError::Sync(_))
        ));
        let merged = wire::joined([bytes, vec![34, 0]]);
        assert!(matches!(
            client.call_raw(b::APPLY_BOOSTS, merged, 250).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_rejection_is_exclusive_and_preserves_independent_withdrawals() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db)).await;
    let g = client.session_generation().unwrap();
    let rooms = g.activity.boost_status.get().unwrap();
    let mut request = apply(None);
    request.expected_revision = u64::MAX;
    let bytes = request.encode_to_vec();
    let rejection = wire::message(
        4,
        wire::joined([
            wire::scalar(2, request.expected_revision),
            wire::message(1, &request.request_id),
        ]),
    );
    let send = || client.call_raw(b::APPLY_BOOSTS, bytes.clone(), 3000);
    let result = exchange(
        &mut calls,
        b::APPLY_BOOSTS,
        &bytes,
        rejection.clone(),
        send(),
    )
    .await;
    #[cfg(tinkle_boost_rejection)]
    assert_eq!(result.unwrap(), rejection);
    #[cfg(not(tinkle_boost_rejection))]
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    let hint = sibling(
        3,
        Change::BoostStatusChanged(p::BoostStatusChanged {
            target: Some(GROUP),
            revision: 12,
        }),
    );
    for bad in [
        wire::joined([hint, rejection.clone()]),
        wire::joined([rejection.clone(), wire::message(3, [255])]),
        wire::joined([wire::scalar(3, 0), rejection.clone()]),
        wire::joined([wire::message(3, []), rejection.clone()]),
        wire::joined([rejection.clone(), wire::scalar(1, 0)]),
        wire::message(
            4,
            wire::joined([
                wire::message(1, &request.request_id),
                wire::scalar(2, 1),
                wire::scalar(2, request.expected_revision),
            ]),
        ),
        wire::joined([rejection.clone(), rejection]),
    ] {
        assert!(matches!(
            exchange(&mut calls, b::APPLY_BOOSTS, &bytes, bad, send()).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(rooms.saw_floor(tinkle_sdk_storage::boosts::Room::Group(17), 12));
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_unknown_outcome_field_never_establishes_acceptance() {
    let (client, host, mut calls) = connected(None).await;
    let req = apply(Some(CHANNEL));
    // Field 4 is unknown on the published descriptor. A matched contract
    // must still refuse any other unknown outcome.
    let rejection = wire::message(
        if cfg!(tinkle_boost_rejection) { 5 } else { 4 },
        wire::joined([
            wire::message(1, &req.request_id),
            wire::scalar(2, req.expected_revision),
        ]),
    );
    let acceptance = receipt(9, Some(slot(Some(CHANNEL)))).encode_to_vec();
    for bytes in [
        rejection.clone(),
        wire::joined([rejection.clone(), acceptance.clone()]),
        wire::joined([acceptance, rejection]),
    ] {
        let result = exchange(
            &mut calls,
            b::APPLY_BOOSTS,
            &req.encode_to_vec(),
            bytes,
            async {
                Ok(client
                    .boosts()
                    .apply_boosts(req.clone())
                    .await?
                    .encode_to_vec())
            },
        )
        .await;
        assert!(matches!(result, Err(TinkleError::Codec(_))));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn boost_move_retires_held_inventory_and_rooms_are_authorized_separately() {
    let (client, host, mut calls) = connected(None).await;
    let boosts = client.boosts();
    let old = p::GetMyBoostsResponse {
        my_boosts: Some(p::MyBoosts {
            revision: 8,
            slot: Some(slot(Some(GROUP))),
        }),
    }
    .encode_to_vec();
    let inventory = || async {
        Ok(boosts
            .get_my_boosts(p::GetMyBoostsRequest {})
            .await?
            .encode_to_vec())
    };
    assert_eq!(
        exchange(&mut calls, b::GET_MY_BOOSTS, &[], old.clone(), inventory())
            .await
            .unwrap(),
        old
    );
    let mut older = Box::pin(inventory());
    let (sent, held) = tokio::select! {
        _ = &mut older => panic!("missing owner read"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, b::GET_MY_BOOSTS);
    let request = apply(Some(CHANNEL)).encode_to_vec();
    exchange(
        &mut calls,
        b::APPLY_BOOSTS,
        &request,
        receipt(9, Some(slot(Some(CHANNEL)))).encode_to_vec(),
        client.call_raw(b::APPLY_BOOSTS, request.clone(), 3000),
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(old)).unwrap();
    assert!(matches!(older.await, Err(TinkleError::Sync(_))));
    for (room, denied) in [
        (GROUP, true),
        (CHANNEL, false),
        (CHANNEL, true),
        (GROUP, false),
    ] {
        let req = p::GetBoostStatusRequest { target: Some(room) };
        let mut read = Box::pin(boosts.get_boost_status(req));
        let (sent, reply) = tokio::select! {
            _ = &mut read => panic!("missing room read"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, b::GET_BOOST_STATUS);
        assert_eq!(sent.payload, req.encode_to_vec());
        if denied {
            reply
                .send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::NotFound as i32,
                    message: "private".into(),
                }))
                .unwrap();
            let err = read.await.unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::NotFound);
            assert!(!err.to_string().contains("private"));
        } else {
            let status = p::GetBoostStatusResponse {
                revision: 2,
                active_boost_count: 1,
                shared_pin_limit: 7,
            };
            reply
                .send(Outcome::Payload(status.encode_to_vec()))
                .unwrap();
            assert_eq!(read.await.unwrap(), status);
        }
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_room_status_cannot_survive_release_even_when_the_reply_omits_hints() {
    let (client, host, mut calls) = connected(None).await;
    let room = p::GetBoostStatusRequest {
        target: Some(GROUP),
    }
    .encode_to_vec();
    let status = p::GetBoostStatusResponse {
        revision: 75,
        active_boost_count: 1,
        shared_pin_limit: 7,
    }
    .encode_to_vec();
    let read = || client.call_raw(b::GET_BOOST_STATUS, room.clone(), 3000);
    exchange(
        &mut calls,
        b::GET_BOOST_STATUS,
        &room,
        status.clone(),
        read(),
    )
    .await
    .unwrap();
    let mut prior = Box::pin(read());
    let (sent, held) = tokio::select! {
        _ = &mut prior => panic!("missing status"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.payload, room);
    let bytes = apply(None).encode_to_vec();
    exchange(
        &mut calls,
        b::APPLY_BOOSTS,
        &bytes,
        receipt(9, Some(slot(None))).encode_to_vec(),
        client.call_raw(b::APPLY_BOOSTS, bytes.clone(), 3000),
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(status)).unwrap();
    assert!(matches!(prior.await, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lost_boost_never_reissues_or_infers_an_assignment() {
    let request = apply(Some(CHANNEL)).encode_to_vec();
    let (client, host, mut calls) = connected(None).await;
    let mut work = Box::pin(client.call_raw(b::APPLY_BOOSTS, request.clone(), 3000));
    let (sent, _reply) = tokio::select! {
        _ = &mut work => panic!("missing assignment"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.payload, request);
    assert!(matches!(
        client.call_raw(b::GET_MY_BOOSTS, vec![], 250).await,
        Err(TinkleError::Sync(_))
    ));
    assert!(matches!(
        client.call_raw(b::APPLY_BOOSTS, request.clone(), 250).await,
        Err(TinkleError::Sync(_))
    ));
    host.suspend();
    assert!(work.await.unwrap_err().is_unknown_outcome());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    tokio::time::timeout(
        WAIT,
        sticker_command_tests::interrupted(b::APPLY_BOOSTS, request),
    )
    .await
    .unwrap();
}
