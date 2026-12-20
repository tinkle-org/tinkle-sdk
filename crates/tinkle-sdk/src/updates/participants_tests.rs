//! Exercise the supervised branch with the Returning transport and no UI demand.
use super::*;
use crate::chats::LocalCoverage::{Complete, Partial, Unknown};

fn public(rev: i64) -> p::Message {
    let mut m = poll_body(rev, false, &[0, 1], false);
    let Some(p::media::Media::Poll(poll)) = m.media.as_mut().unwrap().media.as_mut() else {
        panic!()
    };
    poll.public_voters = true;
    let results = poll.results.as_mut().unwrap();
    results.total_voters = 2;
    results.results[1].voters = 2;
    m
}

fn votes() -> p::GetPollVotesResponse {
    p::GetPollVotesResponse {
        count: 2,
        voters: vec![
            p::PollVoter {
                user_id: i64::MAX,
                options: vec![vec![0, 255].into()],
                ..Default::default()
            },
            p::PollVoter {
                user_id: 42,
                options: vec![vec![0, 255].into(), vec![255, 0].into()],
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

fn reactors(peer_id: i64, next: Option<&str>) -> p::ListMessageReactionsResponse {
    p::ListMessageReactionsResponse {
        count: 6,
        reactions: reacted(1)
            .reactions
            .unwrap()
            .results
            .into_iter()
            .map(|r| p::PeerReaction {
                peer_id,
                reaction: r.reaction,
                ..Default::default()
            })
            .collect(),
        next_offset: next.map(str::to_owned),
        ..Default::default()
    }
}

async fn until_checked(sql: &rusqlite::Connection, n: i64) {
    while count(sql, "participant_pages") < n {
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn participants_repair_without_browsing_then_page_filter_and_invalidate_locally() {
    run(async |client, reader, _, db, sql, calls| {
        put(db, &reacted(1));
        put(db, &public(1));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let exercise = async {
            for (peer, prior, next) in [(i64::MAX, None, Some("wire")), (42, Some("wire"), None)] {
                let (req, reply) = calls.0.recv().await.unwrap();
                assert_eq!(req.method, rpc::LIST_MESSAGE_REACTIONS);
                let req = p::ListMessageReactionsRequest::decode(&*req.payload).unwrap();
                assert_eq!(req.message_id, 1);
                assert_eq!(req.offset.as_deref(), prior);
                assert!(req.reaction.is_none());
                reply
                    .send(Outcome::Payload(reactors(peer, next).encode_to_vec()))
                    .unwrap();
            }
            let (req, reply) = calls.0.recv().await.unwrap();
            assert_eq!(req.method, rpc::GET_POLL_VOTES);
            let req = p::GetPollVotesRequest::decode(&*req.payload).unwrap();
            assert_eq!(req.message_id, 2);
            assert!(req.option.is_none());
            reply
                .send(Outcome::Payload(votes().encode_to_vec()))
                .unwrap();
            until_checked(sql, 2).await;
        };
        tokio::select! {
            r = reader.run_participants() => panic!("repair stopped: {r:?}"),
            () = exercise => {}
        }
        let all = chat.local_reactors(1, None, None, 3).await.unwrap();
        assert_eq!((all.coverage, all.total_count), (Complete, Some(6)));
        let next = all.older.unwrap();
        assert_ne!(next, "wire");
        let custom = || {
            Some(RecentReaction::Custom {
                custom_emoji_id: 9,
                asset_version: u64::MAX,
                emoticon: "⭐".into(),
            })
        };
        assert!(chat
            .local_reactors(1, custom(), Some(next.clone()), 1)
            .await
            .is_err());
        assert!(chat
            .local_reactors(2, None, Some(next.clone()), 1)
            .await
            .is_err());
        let page = chat.local_reactors(1, custom(), None, 1).await.unwrap();
        assert_eq!(page.total_count, Some(2));
        assert_eq!(page.reactors[0].peer_id, i64::MAX);
        let page = chat
            .local_reactors(1, custom(), page.older, 100)
            .await
            .unwrap();
        assert_eq!(page.reactors[0].peer_id, 42);
        assert!(page.older.is_none());
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        let first = Some(poll.options[0].handle.clone());
        let second = Some(poll.options[1].handle.clone());
        let page = chat
            .local_poll_voters(2, first.clone(), None, 1)
            .await
            .unwrap();
        assert_eq!(page.voters, [42]);
        assert_eq!((page.coverage, page.total_count), (Complete, Some(1)));
        let page = chat
            .local_poll_voters(2, second.clone(), None, 1)
            .await
            .unwrap();
        assert_eq!(page.voters, [i64::MAX]);
        assert_eq!(page.total_count, Some(2));
        assert!(chat
            .local_poll_voters(2, first.clone(), page.older.clone(), 1)
            .await
            .is_err());
        let rest = chat
            .local_poll_voters(2, second, page.older, 1)
            .await
            .unwrap();
        assert_eq!(rest.voters, [42]);
        let all = chat.local_poll_voters(2, None, None, 2).await.unwrap();
        assert_eq!(all.voters, [i64::MAX, 42]);
        put(db, &poll_body(2, false, &[1], false));
        let hidden = chat.local_poll_voters(2, None, None, 1).await.unwrap();
        assert_eq!((hidden.coverage, hidden.total_count), (Unknown, None));
        assert!(hidden.voters.is_empty());
        assert!(chat.local_poll_voters(2, first, None, 1).await.is_err());
        put(db, &reacted(2));
        assert!(chat.local_reactors(1, None, Some(next), 1).await.is_err());
        let unknown = chat.local_reactors(1, None, None, 1).await.unwrap();
        assert_eq!(unknown.coverage, Unknown);
        assert_eq!(count(sql, "participant_pages"), 0);
        assert!(chat.local_reactors(1, None, None, 0).await.is_err());
        assert!(chat.local_poll_voters(2, None, None, 101).await.is_err());
        assert!(timeout(Duration::from_millis(50), calls.0.recv())
            .await
            .is_err());
    })
    .await;
}

#[tokio::test]
async fn participants_batch_supplements_only_absent_summaries_and_caps_prefix() {
    run(async |client, reader, _, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &body(1, 1));
        put(db, &body(3, 1));
        let deployment = reader.recipient_deployment().await.unwrap();
        let (jobs, _) = db
            .participant_repairs(USER, &deployment, 1, &Default::default())
            .unwrap();
        let exercise = async {
            let (req, reply) = calls.0.recv().await.unwrap();
            assert_eq!(req.method, rpc::BATCH_GET_MESSAGE_REACTIONS);
            let req = p::BatchGetMessageReactionsRequest::decode(&*req.payload).unwrap();
            assert_eq!(req.message_ids, [1, 3]);
            let batch = p::BatchGetMessageReactionsResponse {
                reactions: vec![
                    reacted(1).reactions.unwrap(),
                    p::MessageReactions {
                        message_id: 3,
                        ..Default::default()
                    },
                ],
            };
            reply.send(Outcome::Payload(batch.encode_to_vec())).unwrap();
            for i in 0..4 {
                let (req, reply) = calls.0.recv().await.unwrap();
                assert_eq!(req.method, rpc::LIST_MESSAGE_REACTIONS);
                let mut list = reactors(42 + i / 3, Some(&i.to_string()));
                list.reactions = vec![list.reactions.remove(i as usize % 3)];
                reply.send(Outcome::Payload(list.encode_to_vec())).unwrap();
            }
        };
        let (result, ()) = tokio::join!(reader.repair_participants(42, jobs, true), exercise);
        result.unwrap();
        assert_eq!(count(sql, "participant_pages"), 2);
        let list = chat.local_reactors(1, None, None, 100).await.unwrap();
        assert_eq!((list.coverage, list.total_count), (Partial, Some(6)));
        assert_eq!(list.reactors.len(), 4);
        assert!(list.older.is_none());
        let summary = chat.local_reactions(1).await.unwrap().results.unwrap();
        assert_eq!(summary.len(), 3);
        let empty = chat.local_reactors(3, None, None, 100).await.unwrap();
        assert_eq!((empty.coverage, empty.total_count), (Complete, Some(0)));
        put(db, &body(1, 2));
        assert!(chat.local_reactions(1).await.unwrap().results.is_none());
    })
    .await;
}

#[tokio::test]
async fn participants_reject_malformed_denied_and_late_poll_pages() {
    run(async |client, reader, _, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &public(1));
        let deployment = reader.recipient_deployment().await.unwrap();
        for case in 0..4 {
            let (jobs, _) = db
                .participant_repairs(USER, &deployment, case, &Default::default())
                .unwrap();
            let exercise = async {
                let (req, reply) = calls.0.recv().await.unwrap();
                assert_eq!(req.method, rpc::GET_POLL_VOTES);
                let mut page = votes();
                match case {
                    0 => page.voters[0].user_id = 42,
                    1 => {}
                    3 => {
                        let error = RpcError {
                            code: syntra_core::ErrorCode::PermissionDenied as i32,
                            message: "denied".into(),
                        };
                        reply.send(Outcome::Error(error)).unwrap();
                        return;
                    }
                    _ => put(db, &public(2)),
                }
                reply.send(Outcome::Payload(page.encode_to_vec())).unwrap();
            };
            let (result, ()) = tokio::join!(reader.repair_participants(42, jobs, false), exercise);
            assert_eq!(result.is_err(), case == 2, "case {case}: {result:?}");
            if case == 3 {
                assert!(chat.local_poll_voters(2, None, None, 5).await.is_err());
                let query = "SELECT projection IS NULL FROM participant_pages";
                assert!(sql.query_row(query, [], |r| r.get::<_, bool>(0)).unwrap());
                break;
            }
            let page = chat.local_poll_voters(2, None, None, 5).await.unwrap();
            assert_eq!(page.voters.is_empty(), case != 1, "case {case}");
            assert_eq!(page.total_count, (case == 1).then_some(2));
        }
    })
    .await;
}

#[tokio::test]
async fn participants_cancelled_repair_does_not_follow_anonymous_offsets_or_publish() {
    run(async |client, reader, _, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &public(1));
        let held = tokio::select! {
            _ = reader.run_participants() => panic!("unexpected worker exit"),
            r = calls.0.recv() => r.unwrap(),
        };
        assert_eq!(held.0.method, rpc::GET_POLL_VOTES);
        held.1
            .send(Outcome::Payload(votes().encode_to_vec()))
            .unwrap();
        let deployment = reader.recipient_deployment().await.unwrap();
        let pending = || {
            db.participant_repairs(USER, &deployment, 9, &Default::default())
                .unwrap()
                .0
        };
        let (result, ()) = tokio::join!(reader.repair_participants(42, pending(), false), async {
            let (r, reply) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::GET_POLL_VOTES);
            put(db, &poll_body(2, false, &[], false));
            let mut list = votes();
            list.voters.pop();
            list.next_offset = Some("must not follow".into());
            reply.send(Outcome::Payload(list.encode_to_vec())).unwrap();
        });
        result.unwrap();
        reader
            .repair_participants(42, pending(), true)
            .await
            .unwrap();
        let page = chat.local_poll_voters(2, None, None, 1).await.unwrap();
        assert_eq!(page.coverage, Unknown);
        assert_eq!(count(sql, "participant_pages"), 0);
    })
    .await;
}

async fn reopen(sql: &rusqlite::Connection) -> Client {
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let offline = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        Arc::new(Storage::open(sql.path().unwrap()).unwrap()),
    );
    offline.set_principal_user_id(42).await;
    offline
}

#[tokio::test]
async fn participants_session_start_repairs_before_first_read_and_reopens_offline() {
    run(async |client, _, _, db, sql, calls| {
        put(db, &public(1));
        client.start(vec![]).await.unwrap();
        let (req, reply) = calls.0.recv().await.unwrap();
        assert_eq!(req.method, rpc::GET_POLL_VOTES);
        reply
            .send(Outcome::Payload(votes().encode_to_vec()))
            .unwrap();
        until_checked(sql, 1).await;
        let offline = reopen(sql).await;
        let chat = offline.chat(ChatId::Room(7)).unwrap();
        let page = chat.local_poll_voters(2, None, None, 1).await.unwrap();
        assert_eq!(page.voters, [i64::MAX]);
        let tail = chat
            .local_poll_voters(2, None, page.older, 1)
            .await
            .unwrap();
        assert_eq!(tail.voters, [42]);
        assert!(!offline.is_connected().await);
        assert!(offline.tracked_targets().await.is_empty());
    })
    .await;
}

/// Drop the losing select branch while its denial is still behind the commit gate.
async fn cancel_after_denial(
    client: &Client,
    calls: &mut Calls,
    method: &str,
    worker: impl std::future::Future,
) {
    let mut worker = Box::pin(worker);
    let (request, reply) = tokio::select! {
        _ = &mut worker => panic!("worker exited before repair"),
        r = calls.0.recv() => r.unwrap(),
    };
    assert_eq!(request.method, method);
    if method == rpc::BATCH_GET_MESSAGE_REACTIONS {
        let batch = p::BatchGetMessageReactionsRequest::decode(&*request.payload).unwrap();
        assert_eq!(batch.message_ids, [3, 4]);
    }
    let held = client.checkpoint_save.lock().await;
    reply
        .send(Outcome::Error(RpcError {
            code: syntra_core::ErrorCode::PermissionDenied as i32,
            message: "denied".into(),
        }))
        .unwrap();
    tokio::select! {
        _ = &mut worker => panic!("worker exited before gate release"),
        () = async {
            while !client.session_state.denied() {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    drop(worker);
    drop(held);
}

#[tokio::test]
async fn participants_list_denial_survives_cancelled_supervision_and_reopen() {
    for method in [rpc::GET_POLL_VOTES, rpc::LIST_MESSAGE_REACTIONS] {
        run(async |client, reader, _, db, sql, calls| {
            let voters = method == rpc::GET_POLL_VOTES;
            let message = if voters { public(1) } else { reacted(1) };
            put(db, &message);
            let deployment = reader.recipient_deployment().await.unwrap();
            let (jobs, _) = db
                .participant_repairs(USER, &deployment, 1, &Default::default())
                .unwrap();
            let (result, ()) = tokio::join!(reader.repair_participants(42, jobs, false), async {
                let (req, reply) = calls.0.recv().await.unwrap();
                assert_eq!(req.method, method);
                let bytes = if voters {
                    votes().encode_to_vec()
                } else {
                    let mut list = reactors(42, None);
                    list.reactions.extend(reactors(7, None).reactions);
                    list.encode_to_vec()
                };
                reply.send(Outcome::Payload(bytes)).unwrap();
            });
            result.unwrap();
            let chat = client.chat(ChatId::Room(7)).unwrap();
            let before = if voters {
                let page = chat.local_poll_voters(2, None, None, 1).await.unwrap();
                assert_eq!(page.voters, [i64::MAX]);
                page.revision
            } else {
                let page = chat.local_reactors(1, None, None, 1).await.unwrap();
                assert_eq!(page.reactors[0].peer_id, 42);
                page.revision
            };
            cancel_after_denial(client, calls, method, client.supervise_chat_lists()).await;
            wait_for_withdrawals(sql, 1).await;
            let offline = reopen(sql).await;
            let chat = offline.chat(ChatId::Room(7)).unwrap();
            if voters {
                let page = chat.local_poll_voters(2, None, None, 1).await.unwrap();
                assert!(page.revision > before && page.voters.is_empty());
                assert_eq!((page.coverage, page.total_count), (Unknown, None));
            } else {
                let page = chat.local_reactors(1, None, None, 1).await.unwrap();
                assert!(page.revision > before && page.reactors.is_empty());
                assert_eq!((page.coverage, page.total_count), (Unknown, None));
            }
        })
        .await;
    }
}

async fn wait_for_withdrawals(sql: &rusqlite::Connection, expected: i64) {
    let query = "SELECT count(*) FROM participant_pages WHERE projection IS NULL";
    timeout(Duration::from_secs(2), async {
        while sql.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap() != expected {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("denied disclosure survived cancellation");
}

#[tokio::test]
async fn participants_batch_denial_withdraws_all_requested_supplements_after_cancellation() {
    run(async |client, reader, _, db, sql, calls| {
        // The first job is unrelated and cannot require ACTIVE before withdrawal.
        put(db, &public(1));
        put(db, &body(3, 1));
        put(db, &body(4, 1));
        let deployment = reader.recipient_deployment().await.unwrap();
        let jobs = |checked| {
            db.participant_repairs(USER, &deployment, checked, &Default::default())
                .unwrap()
                .0
        };
        for job in jobs(1) {
            let mut data = crate::chats::participants::Projection::default();
            let id = job.identity().0;
            if id == 2 {
                data.voters = Some(votes());
            } else {
                let mut summary = reacted(1).reactions.unwrap();
                summary.message_id = id;
                data.summary = Some(summary);
                let mut list = reactors(42, None);
                list.reactions.extend(reactors(7, None).reactions);
                data.reactors = Some(list);
            }
            job.commit(db, Some(data.encode_to_vec()), || true).unwrap();
        }
        let chat = client.chat(ChatId::Room(7)).unwrap();
        for id in [3, 4] {
            let page = chat.local_reactors(id, None, None, 1).await.unwrap();
            assert_eq!(page.reactors[0].peer_id, 42);
        }
        cancel_after_denial(
            client,
            calls,
            rpc::BATCH_GET_MESSAGE_REACTIONS,
            reader.repair_participants(42, jobs(2), true),
        )
        .await;
        wait_for_withdrawals(sql, 2).await;
        let offline = reopen(sql).await;
        let chat = offline.chat(ChatId::Room(7)).unwrap();
        for id in [3, 4] {
            assert!(chat.local_reactions(id).await.unwrap().results.is_none());
            let page = chat.local_reactors(id, None, None, 1).await.unwrap();
            assert!(page.reactors.is_empty());
            assert_eq!((page.coverage, page.total_count), (Unknown, None));
        }
        let other = chat.local_poll_voters(2, None, None, 1).await.unwrap();
        assert_eq!(other.voters, [i64::MAX]);
    })
    .await;
}
