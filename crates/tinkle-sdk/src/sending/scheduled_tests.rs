//! Original encrypted requests, private receipts and explicit recovery only.
use super::*;
use rpc::{CANCEL_SCHEDULED_MESSAGES as CANCEL, GET_SCHEDULED_MESSAGES as GET};

fn cancel(ids: &[i64]) -> p::CancelScheduledMessagesRequest {
    p::CancelScheduledMessagesRequest {
        target: TARGET,
        message_ids: ids.to_vec(),
    }
}

fn get(ids: &[i64], keys: &[i64]) -> p::GetScheduledMessagesRequest {
    p::GetScheduledMessagesRequest {
        target: TARGET,
        message_ids: ids.to_vec(),
        idempotency_keys: keys.to_vec(),
    }
}

fn job(id: i64, key: i64, state: i32) -> p::ScheduledMessage {
    p::ScheduledMessage {
        target: TARGET,
        message_id: id,
        idempotency_key: key,
        scheduled_at: Some(prost_types::Timestamp {
            seconds: 123,
            nanos: 0,
        }),
        state,
        ..Default::default()
    }
}

fn album() -> Vec<p::ScheduledMessage> {
    KEYS.iter()
        .enumerate()
        .map(|(i, &key)| p::ScheduledMessage {
            album_id: Some(17),
            ..job(100 - i as i64, key, 4)
        })
        .collect()
}

fn rows(messages: Vec<p::ScheduledMessage>) -> Vec<u8> {
    p::GetScheduledMessagesResponse { messages }.encode_to_vec()
}

async fn typed_cancel(
    client: &Client,
    calls: &mut Calls,
    ids: &[i64],
    bytes: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    let req = cancel(ids);
    exchange(calls, CANCEL, &req.encode_to_vec(), bytes, async {
        Ok(client
            .messages()
            .cancel_scheduled_messages(req)
            .await?
            .encode_to_vec())
    })
    .await
}

async fn lookup(
    client: &Client,
    calls: &mut Calls,
    req: p::GetScheduledMessagesRequest,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    exchange(calls, GET, &req.encode_to_vec(), bytes, async {
        Ok(client
            .messages()
            .get_scheduled_messages(req)
            .await?
            .encode_to_vec())
    })
    .await
}

#[tokio::test]
async fn selectors_reject_merges_and_mixed_batches_before_any_dispatch() {
    let (client, host, calls) = connected(None).await;
    for method in [CANCEL, GET] {
        let valid = cancel(&[1]).encode_to_vec();
        for bad in [
            valid.repeat(2),
            wire::joined([wire::message(1, [8, 7, 16, 7]), wire::scalar(2, 1)]),
            get(&[1], &[-1]).encode_to_vec(),
            cancel(&[]).encode_to_vec(),
            cancel(&[1, 1]).encode_to_vec(),
            cancel(&[-1]).encode_to_vec(),
            cancel(&(1..=101).collect::<Vec<_>>()).encode_to_vec(),
            get(&[], &[0]).encode_to_vec(),
            get(&[], &[-1, -1]).encode_to_vec(),
        ] {
            assert!(matches!(
                client.call_raw(method, bad, 1000).await,
                Err(TinkleError::Codec(_))
            ));
        }
        let token = crate::CancelToken::new();
        token.cancel();
        assert_eq!(
            client
                .call_raw_cancellable(method, valid, 1000, &token)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn cancellation_expands_once_by_first_selected_group_not_numeric_order() {
    let (client, host, mut calls) = connected(None).await;
    let ids = [99, 7, 100, 8];
    let single = job(7, -33, 4);
    let mut jobs = album();
    jobs.push(single.clone());
    let good = rows(jobs.clone());
    assert_eq!(
        typed_cancel(&client, &mut calls, &ids, good.clone())
            .await
            .unwrap(),
        good
    );
    assert!(typed_cancel(&client, &mut calls, &ids, vec![])
        .await
        .unwrap()
        .is_empty());
    // Unpacked IDs before the target must reach the peer unchanged.
    let payload = wire::joined(
        ids.iter()
            .map(|&id| wire::scalar(2, id as u64))
            .chain([wire::message(1, TARGET.unwrap().encode_to_vec())]),
    );
    assert_eq!(
        exchange(
            &mut calls,
            CANCEL,
            &payload,
            good.clone(),
            client.call_raw_cancellable(CANCEL, payload.clone(), 3000, &crate::CancelToken::new())
        )
        .await
        .unwrap(),
        good
    );
    let mut wrong_order = jobs.clone();
    wrong_order.rotate_right(1);
    let mut split = jobs.clone();
    split.swap(1, 3);
    for bad in [
        rows(wrong_order),
        rows(split),
        good.repeat(2),
        rows(vec![jobs[0].clone()]),
        rows(vec![job(55, 77, 4)]),
        rows(vec![job(7, -33, 3)]),
        rows(vec![job(7, -33, 2)]),
        rows(vec![job(7, -33, 5)]),
        rows(vec![job(7, -33, 1)]),
        rows(vec![job(7, 0, 4)]),
        rows(vec![p::ScheduledMessage {
            message: Some(Default::default()),
            ..single.clone()
        }]),
        rows(vec![p::ScheduledMessage {
            target: None,
            ..single.clone()
        }]),
        rows(vec![p::ScheduledMessage {
            scheduled_at: None,
            ..single.clone()
        }]),
        rows(vec![single.clone(), job(8, -33, 4)]),
        wire::message(
            1,
            wire::joined([wire::scalar(5, 2), single.encode_to_vec()]),
        ),
        rows(
            (1..=11)
                .map(|id| p::ScheduledMessage {
                    album_id: Some(17),
                    ..job(id, id, 4)
                })
                .collect(),
        ),
    ] {
        assert!(matches!(
            typed_cancel(&client, &mut calls, &ids, bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn maximum_expansion_and_empty_receipts_never_create_an_implicit_lookup() {
    let (client, host, mut calls) = connect_as(None, None).await;
    let ids: Vec<_> = (1..=1000).step_by(10).collect();
    let mut jobs: Vec<_> = (1..=1000)
        .map(|id| p::ScheduledMessage {
            album_id: Some((id - 1) / 10 + 1),
            ..job(id, -id, 4)
        })
        .collect();
    let good = rows(jobs.clone());
    assert_eq!(
        typed_cancel(&client, &mut calls, &ids, good.clone())
            .await
            .unwrap(),
        good
    );
    jobs.push(job(1001, -1001, 4));
    assert!(matches!(
        typed_cancel(&client, &mut calls, &ids, rows(jobs)).await,
        Err(TinkleError::Codec(_))
    ));
    let manager = client.live_mgr().await.unwrap();
    let before = manager.action_hint_revision();
    let hint = |message_ids| {
        sibling(
            2,
            Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
                target: TARGET,
                message_ids,
            }),
        )
    };
    for (ids, revision) in [(vec![7, 7], before), (vec![], before + 1)] {
        let reply = wire::joined([hint(ids), addition(2)]);
        assert!(typed_cancel(&client, &mut calls, &[7], reply)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(manager.action_hint_revision(), revision);
    }
    assert_eq!(client.principal().await, crate::sync::UNKNOWN_PRINCIPAL);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

fn snapshot(state: i32) -> p::ScheduledMessage {
    let pending = state == 1;
    p::ScheduledMessage {
        message: Some(p::Message {
            schedule_date: Some(123),
            scheduled_state: if pending { 2 } else { 3 },
            accept_seq: (!pending).then_some(5),
            ..body(rpc::SEND_MESSAGE, 0)
        }),
        ..job(100, KEYS[0], state)
    }
}

#[tokio::test]
async fn exact_signed_lookup_is_an_ordered_subset_and_never_hydrates_history() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let req = get(&[], &KEYS);
    for state in 1..=5 {
        let first = if matches!(state, 1 | 3) {
            snapshot(state)
        } else {
            job(100, KEYS[0], state)
        };
        let bytes = rows(vec![first, job(98, KEYS[2], 4)]);
        assert_eq!(
            lookup(&client, &mut calls, req.clone(), bytes.clone())
                .await
                .unwrap(),
            bytes
        );
    }
    let one = rows(vec![album()[1].clone()]);
    let raw = get(&[99], &[]).encode_to_vec();
    assert_eq!(
        exchange(
            &mut calls,
            GET,
            &raw,
            one.clone(),
            client.call_raw(GET, raw.clone(), 3000)
        )
        .await
        .unwrap(),
        one
    );
    for bad in [
        rows(album()),
        rows(vec![job(98, KEYS[0], 4)]),
        rows(vec![job(99, 0, 1)]),
        rows(vec![job(99, 7, 6)]),
        rows(vec![p::ScheduledMessage {
            album_id: Some(0),
            ..job(99, 7, 3)
        }]),
        wire::message(
            1,
            wire::joined([wire::scalar(1, 98), job(99, 7, 4).encode_to_vec()]),
        ),
    ] {
        assert!(matches!(
            exchange(
                &mut calls,
                GET,
                &raw,
                bad,
                client.call_raw(GET, raw.clone(), 3000)
            )
            .await,
            Err(TinkleError::Codec(_))
        ));
    }
    for bad in [
        rows(vec![job(1, KEYS[2], 2), job(2, KEYS[0], 3)]),
        rows(vec![job(1, KEYS[0], 1), job(1, KEYS[1], 1)]),
        rows(vec![job(1, -999, 4)]),
        rows(vec![job(1, KEYS[0], 0)]),
        rows(vec![snapshot(2)]),
        rows(vec![snapshot(4)]),
        rows(vec![snapshot(5)]),
    ] {
        assert!(matches!(
            lookup(&client, &mut calls, req.clone(), bad).await,
            Err(TinkleError::Codec(_))
        ));
    }
    for field in 0..8 {
        let mut item = snapshot(3);
        let m = item.message.as_mut().unwrap();
        match field {
            0 => m.from_id = 43,
            1 => m.target = None,
            2 => m.message_id += 1,
            3 => m.album_id = Some(5),
            4 => m.accept_seq = None,
            5 => m.schedule_date = Some(456),
            6 => m.scheduled_state = 2,
            _ => m.body_revision = Some(0),
        }
        assert!(matches!(
            lookup(&client, &mut calls, req.clone(), rows(vec![item])).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn withheld_authored_schedule_allows_exact_non_delivery_readback_without_replay() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let sending = client.sending();
    let target = TARGET.unwrap();
    let intent = sending
        .prepare_authored_send(
            42,
            target,
            "withheld".into(),
            AuthoredSendInput::ScheduledText {
                text: "later".into(),
                due: i32::MAX,
            },
        )
        .await
        .unwrap();
    let mut work = Box::pin(sending.retry_authored_send(
        42,
        target,
        intent.operation_id.clone(),
        intent.revision,
        None,
    ));
    let (sent, reply) = tokio::select! {
        res = &mut work => panic!("missing send: {:?}", res.err()),
        sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
    };
    assert_eq!(sent.method, rpc::SEND_MESSAGE);
    let original = p::SendMessageRequest::decode(&*sent.payload).unwrap();
    let key = original.idempotency_key;
    assert_ne!(key, 0);
    reply.send(Outcome::Payload(vec![])).unwrap();
    let accepted = tokio::time::timeout(WAIT, work).await.unwrap().unwrap();
    assert_eq!(accepted.state, AuthoredSendState::AcceptedWithheld);
    let stored = sending.get(intent.operation_id.clone()).await.unwrap();
    assert_eq!(stored.payload, sent.payload);
    assert!(stored.response.is_empty());
    for state in [1, 2, 4, 5] {
        let bytes = rows(vec![job(91, key, state)]);
        assert_eq!(
            lookup(&client, &mut calls, get(&[], &[key]), bytes.clone())
                .await
                .unwrap(),
            bytes
        );
    }
    let canceled = rows(vec![job(91, key, 4)]);
    assert_eq!(
        typed_cancel(&client, &mut calls, &[91], canceled.clone())
            .await
            .unwrap(),
        canceled
    );
    assert_eq!(
        sending.authored_sends(42, target).await.unwrap(),
        [accepted]
    );
    assert_eq!(sending.get(intent.operation_id).await.unwrap(), stored);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn conflicting_album_due_times_and_duplicate_delivery_positions_are_invalid() {
    let (client, host, mut calls) = connected(None).await;
    for (seconds, nanos) in [(124, 0), (123, 1)] {
        let mut jobs = album();
        jobs[2].scheduled_at = Some(prost_types::Timestamp { seconds, nanos });
        assert!(matches!(
            typed_cancel(&client, &mut calls, &[99], rows(jobs.clone())).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(matches!(
            lookup(&client, &mut calls, get(&[], &KEYS), rows(jobs)).await,
            Err(TinkleError::Codec(_))
        ));
    }
    let mut second = snapshot(3);
    second.message_id = 99;
    second.idempotency_key = KEYS[1];
    second.message.as_mut().unwrap().message_id = 99;
    assert!(matches!(
        lookup(
            &client,
            &mut calls,
            get(&[100, 99], &[]),
            rows(vec![snapshot(3), second])
        )
        .await,
        Err(TinkleError::Codec(_))
    ));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_lookup_rejects_conflicting_terminal_outcomes_only_within_one_album() {
    use p::ScheduleState::{Canceled, Delivered, Failed};
    let (client, host, mut calls) = connected(None).await;
    let selectors = get(&[100, 99, 98], &[]);
    for (first, other) in [
        (Canceled, Delivered),
        (Delivered, Failed),
        (Failed, Canceled),
    ] {
        let mut jobs = album();
        // An independently selected album between members can have a different
        // terminal outcome. Lookup need not return its other members.
        jobs[0].state = first as i32;
        jobs[1].album_id = Some(18);
        jobs[1].state = other as i32;
        jobs[2].state = first as i32;
        let valid = rows(jobs.clone());
        assert_eq!(
            lookup(&client, &mut calls, selectors.clone(), valid.clone())
                .await
                .unwrap(),
            valid
        );
        jobs[2].state = other as i32;
        assert!(matches!(
            lookup(&client, &mut calls, selectors.clone(), rows(jobs)).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn retained_album_checks_order_key_and_identity_without_changing_the_job() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let req = request(rpc::SEND_ALBUM, Some(123));
    let sending = client.sending();
    let intent = sending.enqueue("retained".into(), req).await.unwrap();
    let mut work = Box::pin(sending.resume(intent.job_id.clone(), SendRetry::Never, None));
    let (sent, reply) = tokio::select! {
        res = &mut work => panic!("missing album: {:?}", res.err()),
        sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
    };
    assert_eq!(sent.method, rpc::SEND_ALBUM);
    assert_eq!(sent.payload, intent.payload);
    reply
        .send(Outcome::Payload(result(rpc::SEND_ALBUM, Some(123))))
        .unwrap();
    let pending = tokio::time::timeout(WAIT, work).await.unwrap().unwrap();
    assert_eq!(pending.state, OutgoingState::AcceptedPending);
    // Lookup follows selector order, while delivery positions follow manifest
    // order, even with an omitted middle member and a rescheduled due time.
    let selected = get(&[98, 100], &[]);
    let mut delivered = album();
    for (slot, item) in delivered.iter_mut().enumerate() {
        item.state = 3;
        item.scheduled_at.as_mut().unwrap().seconds = 456;
        item.message = Some(p::Message {
            scheduled_state: p::MessageScheduledState::Sent as i32,
            schedule_date: Some(456),
            ..body(rpc::SEND_ALBUM, slot as i64)
        });
    }
    delivered.remove(1);
    delivered.reverse();
    let bytes = rows(delivered.clone());
    assert_eq!(
        lookup(&client, &mut calls, selected.clone(), bytes.clone())
            .await
            .unwrap(),
        bytes
    );
    delivered[0].message.as_mut().unwrap().accept_seq = Some(4);
    assert!(matches!(
        lookup(&client, &mut calls, selected, rows(delivered)).await,
        Err(TinkleError::Codec(_))
    ));
    for case in 0..5 {
        let mut bad = album();
        match case {
            0 => bad.swap(0, 2),
            1 => bad.truncate(2),
            2 => bad[0].idempotency_key = -1,
            3 => bad[0].message_id = 101,
            _ => bad.iter_mut().for_each(|j| j.album_id = Some(99)),
        }
        assert!(matches!(
            typed_cancel(&client, &mut calls, &[99], rows(bad)).await,
            Err(TinkleError::Codec(_))
        ));
    }
    let all = rows(album());
    assert_eq!(
        typed_cancel(&client, &mut calls, &[99], all.clone())
            .await
            .unwrap(),
        all
    );
    let one = rows(vec![album()[1].clone()]);
    assert_eq!(
        lookup(&client, &mut calls, get(&[], &[KEYS[1]]), one.clone())
            .await
            .unwrap(),
        one
    );
    for (req, bad) in [
        (
            get(&[], &[KEYS[1]]),
            p::ScheduledMessage {
                message_id: 101,
                ..album()[1].clone()
            },
        ),
        (
            get(&[99], &[]),
            p::ScheduledMessage {
                idempotency_key: -123,
                ..album()[1].clone()
            },
        ),
    ] {
        assert!(matches!(
            lookup(&client, &mut calls, req, rows(vec![bad])).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert_eq!(sending.get(intent.job_id).await.unwrap(), pending);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lost_or_partial_cancel_recovers_by_original_ids_only_after_explicit_lookup() {
    for denied in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scheduled.sqlite");
        let open = || Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
        let (client, host, mut calls) = connected(Some(open())).await;
        let ids = [100, 81, 80, 79];
        let payload = cancel(&ids).encode_to_vec();
        let mut work = Box::pin(client.call_raw(CANCEL, payload.clone(), 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing cancel"),
            sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
        };
        assert_eq!(sent.method, CANCEL);
        assert_eq!(sent.payload, payload);
        if denied {
            reply
                .send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::PermissionDenied as i32,
                    message: "private diagnostic".into(),
                }))
                .unwrap();
        } else {
            host.suspend();
        }
        let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
        if denied {
            assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
            assert!(!error.to_string().contains("private diagnostic"));
        } else {
            // The original scope can retire before the socket error is polled.
            assert!(
                error.is_unknown_outcome() || matches!(error, TinkleError::Sync(_)),
                "{error:?}"
            );
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        drop(client);
        let db = open();
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let observed = rows(vec![job(100, -7, 4), job(80, 11, 2), job(79, 90, 3)]);
        assert_eq!(
            lookup(&client, &mut calls, get(&ids, &[]), observed.clone())
                .await
                .unwrap(),
            observed
        );
        assert!(lookup(&client, &mut calls, get(&[81], &[]), vec![])
            .await
            .unwrap()
            .is_empty());
        assert!(client.sending().jobs().await.unwrap().is_empty());
        assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

fn seed_chat(db: &crate::Storage, owner: &str, chat_id: i64) {
    let row = crate::cache_projector::encode_chat_row(&p::Chat {
        chat_id,
        chat_type: 1,
        title: "original".into(),
        ..Default::default()
    })
    .unwrap();
    db.upsert_chat(owner, &row).unwrap();
}

fn removed_room() -> Vec<u8> {
    sibling(2, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 }))
}

#[tokio::test]
async fn standalone_chat_removal_blocks_reads_until_commit_even_after_waiter_drop() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    seed_chat(&db, OWNER, 7);
    client.cache_read_admission(GET, OWNER).unwrap();
    let mut work = Box::pin(client.call_raw(CANCEL, cancel(&[99]).encode_to_vec(), 3000));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing cancel"),
        sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
    };
    assert_eq!(sent.method, CANCEL);
    let held = client.checkpoint_save.lock().await;
    reply.send(Outcome::Payload(removed_room())).unwrap();
    tokio::select! {
        _ = &mut work => panic!("early delivery"),
        wait = tokio::time::timeout(WAIT, async {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        }) => wait.unwrap(),
    }
    drop(work);
    assert!(db.get_chat(OWNER, 7).unwrap().is_some());
    assert!(matches!(
        client.cache_read_admission(GET, OWNER),
        Err(TinkleError::CursorStore(_))
    ));
    drop(held);
    tokio::time::timeout(WAIT, async {
        while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    client.cache_read_admission(GET, OWNER).unwrap();
    assert!(db.get_chat(OWNER, 7).unwrap().is_none());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn scheduled_chat_removal_withdraws_only_the_original_room_even_on_rejected_receipts() {
    for valid in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rooms.sqlite");
        let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let seed =
            crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                .unwrap();
        db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
            .unwrap();
        for (owner, id) in [(OWNER, 7), (OWNER, 8), ("user:43", 7)] {
            seed_chat(&db, owner, id);
        }
        let receipt = rows(vec![job(99, -1, if valid { 4 } else { 1 })]);
        let mixed = wire::joined([
            removed_room(),
            addition(2),
            receipt.clone(),
            removed_room(),
            sibling(2, Change::ChatChanged(p::ChatChanged { chat_id: 7 })),
        ]);
        let response = typed_cancel(&client, &mut calls, &[99], mixed).await;
        if valid {
            assert_eq!(response.unwrap(), receipt);
        } else {
            assert!(matches!(response, Err(TinkleError::Codec(_))));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        let reopened = crate::Storage::open(path.to_str().unwrap()).unwrap();
        assert!(reopened.get_chat(OWNER, 7).unwrap().is_none());
        assert!(reopened.get_chat(OWNER, 8).unwrap().is_some());
        assert!(reopened.get_chat("user:43", 7).unwrap().is_some());
        assert_eq!(reopened.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
        assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), Some(21));
    }
}

#[tokio::test]
async fn updates_are_not_receipts_and_independent_removals_survive_bad_results() {
    for valid in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("siblings.sqlite");
        let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let seed =
            crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                .unwrap();
        for owner in [OWNER, "user:43"] {
            db.apply_journal_page_fenced(owner, ROOM, &seed, 21, 0)
                .unwrap();
        }
        let mgr = client.live_mgr().await.unwrap();
        let before = mgr.action_hint_revision();
        let hint = sibling(
            2,
            Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
                target: TARGET,
                message_ids: vec![99],
            }),
        );
        let receipt = rows(vec![job(99, -1, 4)]);
        let mixed = wire::joined([
            addition(2),
            hint.clone(),
            wire::message(2, [0xff]),
            wire::message(2, wire::message(999, [])),
            if valid {
                receipt.clone()
            } else {
                wire::message(1, [0xff])
            },
            removal(2, 100),
            wire::message(2, identity(KEYS[0]).encode_to_vec()),
            hint,
            removal(2, 100),
            addition(2),
        ]);
        if valid {
            assert_eq!(
                typed_cancel(&client, &mut calls, &[99], mixed)
                    .await
                    .unwrap(),
                receipt
            );
        } else {
            let req = cancel(&[99]);
            assert!(matches!(
                exchange(&mut calls, CANCEL, &req.encode_to_vec(), mixed, async {
                    let r: p::CancelScheduledMessagesResponse =
                        client.messages().call(CANCEL, &req, 3000).await?;
                    Ok(r.encode_to_vec())
                })
                .await,
                Err(TinkleError::Codec(_))
            ));
        }
        assert_eq!(mgr.action_hint_revision(), before + 1);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        let reopened = crate::Storage::open(path.to_str().unwrap()).unwrap();
        assert!(reopened.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
        assert_eq!(reopened.cached_message_ids("user:43", ROOM).unwrap(), [100]);
        assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), Some(21));
    }
}

#[tokio::test]
async fn held_replies_never_cross_the_original_cache_or_target_boundary() {
    for (method, replace) in [(GET, true), (GET, false), (CANCEL, true), (CANCEL, false)] {
        let db = Arc::new(crate::Storage::open_in_memory().unwrap());
        let (client, host, mut calls) = connected(Some(db.clone())).await;
        let payload = cancel(&[100]).encode_to_vec();
        let mut work = Box::pin(client.call_raw(method, payload.clone(), 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing request"),
            sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        if replace {
            db.clear_principal(OWNER).unwrap();
        } else {
            db.mark_rebuild(OWNER, ROOM).unwrap();
            db.install_snapshot(OWNER, ROOM, 21, 0, None).unwrap();
        }
        let seed =
            crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                .unwrap();
        if replace {
            let generation = db.capture_message_scope(OWNER, ROOM).unwrap().generation();
            db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, generation)
                .unwrap();
            seed_chat(&db, OWNER, 7);
        }
        let bytes = if method == GET {
            rows(vec![snapshot(3)])
        } else if replace {
            wire::joined([rows(vec![job(100, -1, 4)]), removal(2, 100), removed_room()])
        } else {
            rows(vec![job(100, -1, 4)])
        };
        reply.send(Outcome::Payload(bytes)).unwrap();
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        if replace {
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
            assert!(db.get_chat(OWNER, 7).unwrap().is_some());
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn cancellation_of_the_wait_cannot_drop_a_received_withdrawal_or_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocked.sqlite");
    let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let generation = client.session_generation().unwrap();
    seed_chat(&db, OWNER, 7);
    let seed =
        crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0)).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, 0)
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER block_primary BEFORE INSERT ON message_repairs_v1
         BEGIN SELECT RAISE(ABORT,'blocked'); END;
         CREATE TRIGGER block_retry BEFORE INSERT ON message_retry_v1
         BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
    let token = crate::CancelToken::new();
    let payload = cancel(&[99]).encode_to_vec();
    let mut work = Box::pin(client.call_raw_cancellable(CANCEL, payload.clone(), 3000, &token));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("missing cancel"),
        sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
    };
    assert_eq!(sent.method, CANCEL);
    assert_eq!(sent.payload, payload);
    let held = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Payload(wire::joined([
            rows(vec![job(99, -99, 4)]),
            removal(2, 100),
            removed_room(),
            addition(2),
        ])))
        .unwrap();
    tokio::select! {
        _ = &mut work => panic!("early delivery"),
        wait = tokio::time::timeout(WAIT, async {
            while client.pending_message_withdrawals.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        }) => wait.unwrap(),
    }
    token.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, work)
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        crate::ErrorCode::Cancelled
    );
    host.close().await;
    tokio::time::timeout(WAIT, generation.closed.cancelled())
        .await
        .unwrap();
    drop(held);
    tokio::time::timeout(WAIT, async {
        while client.pending_message_withdrawals.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(calls.is_empty());
    client.close().await;
    let reopened = crate::Storage::open(path.to_str().unwrap()).unwrap();
    assert!(reopened.get_chat(OWNER, 7).unwrap().is_none());
    assert!(reopened.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(reopened.load_journal(OWNER, ROOM).unwrap(), Some(21));
    assert!(reopened
        .message_repairs_pending(OWNER, generation.message_deployment.get().unwrap())
        .unwrap());
}

#[tokio::test]
async fn foreign_owner_is_rejected_and_signout_fences_delayed_results() {
    let (client, host, calls) = connect_as(None, Some(43)).await;
    for method in [GET, CANCEL] {
        assert!(client
            .call_raw(method, cancel(&[100]).encode_to_vec(), 1000)
            .await
            .is_err());
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;

    for method in [GET, CANCEL] {
        let (client, host, mut calls) = connected(None).await;
        let mut work = Box::pin(client.call_raw(method, cancel(&[100]).encode_to_vec(), 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing request"),
            sent = tokio::time::timeout(WAIT, calls.recv()) => sent.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        client
            .authorization
            .sign_out(crate::SessionSignOutReason::SelfLogout);
        let item = if method == GET {
            snapshot(3)
        } else {
            job(100, -7, 4)
        };
        reply.send(Outcome::Payload(rows(vec![item]))).unwrap();
        assert!(tokio::time::timeout(WAIT, work).await.unwrap().is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}
