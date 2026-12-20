use super::*;

#[tokio::test]
async fn supervised_success_settles_the_reservation_without_a_speculative_read() {
    run(async |client, _, _, db, sql, calls| {
        put(db, &poll_body(1, false, &[], false));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        client.start(vec![]).await.unwrap();
        let (result, ()) = tokio::join!(chat.close_poll(2), async {
            let (r, reply) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::CLOSE_POLL);
            assert_eq!(count(sql, "engagement_refresh_v1"), 1);
            assert!(timeout(Duration::from_millis(100), calls.0.recv())
                .await
                .is_err());
            reply
                .send(Outcome::Payload(
                    p::ClosePollResponse {
                        message: Some(poll_body(2, false, &[], true)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        });
        result.unwrap();
        assert!(chat.local_poll(2).await.unwrap().poll.unwrap().closed);
        assert_eq!(count(sql, "engagement_refresh_v1"), 0);
        assert_eq!(count(sql, "message_repairs_v1"), 0);
    })
    .await;
}

#[tokio::test]
async fn retired_socket_rearms_a_parked_close_and_reopens_with_read_demand() {
    run(async |client, _, _, db, sql, calls| {
        let deployment = client.recipient_deployment().await.unwrap();
        put(db, &poll_body(1, false, &[0], false));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let mut close = Box::pin(chat.close_poll(2));
        let (r, reply) = tokio::select! {
            result = &mut close => panic!("no dispatch: {result:?}"),
            call = calls.0.recv() => call.unwrap(),
        };
        assert_eq!(r.method, rpc::CLOSE_POLL);
        let early = db
            .next_engagement_refresh(USER, &deployment, 0)
            .unwrap()
            .unwrap();
        assert!(early.force_poll);
        assert!(client.teardown_connection().await);
        // The request future is still alive but is not polled again. A read
        // finishing under the old serial cannot retire the replacement.
        while !db.message_repairs_pending(USER, &deployment).unwrap() {
            sleep(Duration::from_millis(5)).await;
        }
        db.finish_poll_refresh(USER, &deployment, early.serial)
            .unwrap();
        let reopened = Storage::open(sql.path().unwrap()).unwrap();
        let pending = reopened
            .next_engagement_refresh(USER, &deployment, 0)
            .unwrap()
            .unwrap();
        assert!(pending.force_poll && pending.serial > early.serial);
        assert_eq!((pending.target.as_str(), pending.message_id), (ROOM, 2));
        assert!(reopened
            .next_engagement_refresh("user:43", &deployment, 0)
            .unwrap()
            .is_none());
        assert!(reopened
            .next_engagement_refresh(USER, "other", 0)
            .unwrap()
            .is_none());
        let _ = reply.send(Outcome::Payload(vec![]));
        drop(close);
        assert!(!chat.local_poll(2).await.unwrap().poll.unwrap().closed);
    })
    .await;
}

#[tokio::test]
async fn failed_engagement_reservation_blocks_all_three_writes() {
    run(async |client, _, _, db, sql, calls| {
        put(db, &poll_body(1, false, &[], false));
        put(db, &body(1, 1));
        sql.execute_batch(
            "CREATE TRIGGER fail_read BEFORE INSERT ON engagement_refresh_v1
            BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
        let chat = client.chat(ChatId::Room(7)).unwrap();
        assert!(chat.vote_poll(2, vec![]).await.is_err());
        assert!(chat.close_poll(2).await.is_err());
        assert!(chat
            .replace_reactions(1, replacements(), true, true)
            .await
            .is_err());
        assert!(calls.0.is_empty());
        assert_eq!(count(sql, "engagement_refresh_v1"), 0);
    })
    .await;
}

#[tokio::test]
async fn dropped_or_lost_engagement_replies_rearm_exact_reads_without_replay() {
    for method in [rpc::SEND_VOTE, rpc::CLOSE_POLL, rpc::SEND_REACTION] {
        for dropped in [false, true] {
            run(async |client, _, _, db, sql, calls| {
                let reacting = method == rpc::SEND_REACTION;
                let closing = method == rpc::CLOSE_POLL;
                let initial = if reacting { body(1, 1) } else { poll_body(1, false, &[], false) };
                put(db, &initial);
                let chat = client.chat(ChatId::Room(7)).unwrap();
                let mut command = Box::pin(async {
                    if reacting {
                        chat.replace_reactions(1, replacements(), true, true).await
                    } else if closing {
                        chat.close_poll(2).await
                    } else {
                        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
                        chat.vote_poll(2, vec![poll.options[1].handle.clone()]).await
                    }
                });
                let (request, reply) = tokio::select! {
                    result = &mut command => panic!("no dispatch: {result:?}"),
                    call = calls.0.recv() => call.unwrap(),
                };
                assert_eq!(request.method, method);
                // A racing supervisor completed its initial reads before acceptance.
                let expected = if reacting { 2 } else { 1 };
                assert_eq!(sql.execute("DELETE FROM engagement_refresh_v1", []).unwrap(), expected);
                if dropped {
                    drop(command);
                    let _ = reply.send(Outcome::Payload(vec![]));
                } else {
                    reply.send(Outcome::Error(RpcError { code: 14, message: "unknown".into() })).unwrap();
                    assert!(matches!(command.await, Err(SendError::Rpc(_))));
                }
                let deployment = client.recipient_deployment().await.unwrap();
                while !db.message_repairs_pending(USER, &deployment).unwrap() {
                    sleep(Duration::from_millis(5)).await;
                }
                assert_eq!(count(sql, "engagement_refresh_v1"), expected as i64);
                assert!(calls.0.is_empty());
                client.start(vec![]).await.unwrap();
                let mut exact = false;
                let mut recent = false;
                // Neither a journal nor the first history page is guaranteed to
                // contain the affected message. Only the exact read returns it.
                loop {
                    let (r, send) = tokio::select! {
                        call = calls.0.recv() => call.unwrap(),
                        _ = sleep(Duration::from_millis(10)) => {
                            if exact && (!reacting || recent) && count(sql, "engagement_refresh_v1") == 0
                                && !db.message_repairs_pending(USER, &deployment).unwrap() {break;}
                            continue;
                        }
                    };
                    let bytes = match r.method.as_str() {
                        rpc::GET_POLL_RESULTS if !reacting => {
                            assert!(!exact);
                            exact = true;
                            let req = p::GetPollResultsRequest::decode(&*r.payload).unwrap();
                            assert_eq!((req.target, req.message_id), (initial.target, 2));
                            p::GetPollResultsResponse {
                                message: Some(poll_body(2, false, if closing { &[] } else { &[1] }, closing)),
                                ..Default::default()
                            }.encode_to_vec()
                        }
                        rpc::GET_MESSAGES if reacting => {
                            assert!(!exact);
                            exact = true;
                            let req = p::GetMessagesRequest::decode(&*r.payload).unwrap();
                            assert_eq!((req.target, req.message_ids), (initial.target, vec![1]));
                            p::GetMessagesResponse { messages: vec![reacted(2)], ..Default::default() }.encode_to_vec()
                        }
                        rpc::GET_RECENT_REACTIONS if reacting => {
                            assert!(!recent);
                            recent = true;
                            send.send(choices()).unwrap();
                            continue;
                        }
                        rpc::GET_HISTORY => p::GetHistoryResponse { more_available:Some(false), ..Default::default() }.encode_to_vec(),
                        rpc::LIST_MESSAGE_CHANGES => p::ListMessageChangesResponse { more_available:Some(false), ..Default::default() }.encode_to_vec(),
                        rpc::LIST_MESSAGE_REACTIONS | rpc::BATCH_GET_MESSAGE_REACTIONS => vec![],
                        other => panic!("unexpected dispatch after {method}: {other}"),
                    };
                    send.send(Outcome::Payload(bytes)).unwrap();
                }
                if reacting {
                    assert_eq!(chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3);
                    assert_eq!(client.local_recent_reactions().await.unwrap().choices.unwrap().len(), 3);
                    let retained: Vec<u8> = sql.query_row("SELECT body FROM community_intent_v1", [], |r| r.get(0)).unwrap();
                    assert_eq!(request.payload, retained);
                } else {
                    let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
                    assert_eq!(poll.closed, closing);
                    assert_eq!(poll.options[1].chosen, Some(!closing));
                }
                assert_eq!(sql.query_row("SELECT checkpoint FROM recipient_updates_v1", [], |r|r.get::<_,Vec<u8>>(0)).unwrap(), b"cut");
            }).await;
        }
    }
}
