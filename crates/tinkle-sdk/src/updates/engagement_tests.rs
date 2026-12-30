//! Reuse the Returning transport, held requests and independent SQLite connection.
use super::*;
use crate::{ChatId, SendError};
use tinkle_sdk_schema::methods::messagesservice as rpc;

const ROOM: &str = "target:room:7";

#[path = "engagement_command_tests.rs"]
mod commands;
#[path = "engagement_recipient_tests.rs"]
mod recipient;
#[path = "engagement_refresh_tests.rs"]
mod refresh;
#[path = "engagement_repair_tests.rs"]
mod repair;

#[path = "participants_tests.rs"]
mod participants_tests;

fn body(id: i64, revision: i64) -> p::Message {
    p::Message {
        target: Some(parse_target_key(ROOM).unwrap()),
        message_id: id,
        accept_seq: Some(99 - id),
        from_id: 42,
        body_revision: Some(revision),
        ..Default::default()
    }
}

fn reacted(rev: i64) -> p::Message {
    let results = [
        choice(0, None),
        choice(9, Some(u64::MAX)),
        choice(9, Some(1)),
    ]
    .into_iter()
    .map(|reaction| p::ReactionCount {
        reaction: Some(reaction),
        count: 2,
        chosen: true,
    })
    .collect();
    p::Message {
        reactions: Some(p::MessageReactions {
            message_id: 1,
            results,
            ..Default::default()
        }),
        ..body(1, rev)
    }
}

fn poll_body(rev: i64, quiz: bool, chosen: &[usize], closed: bool) -> p::Message {
    let answers: Vec<_> = [vec![255, 0], vec![0, 255]]
        .into_iter()
        .map(|option| p::PollAnswer {
            option: option.into(),
            text: "same text".into(),
        })
        .collect();
    let results = answers
        .iter()
        .enumerate()
        .map(|(i, a)| p::PollAnswerResult {
            option: a.option.clone(),
            voters: i32::from(chosen.contains(&i)),
            chosen: chosen.contains(&i),
            correct: (quiz && (closed || !chosen.is_empty())).then_some(i == 0),
        })
        .collect();
    let poll = p::Poll {
        id: 91,
        question: "Which?".into(),
        answers,
        closed,
        quiz,
        multiple_choice: !quiz,
        results: Some(p::PollResults {
            total_voters: i32::from(!chosen.is_empty()),
            results,
        }),
        ..Default::default()
    };
    p::Message {
        media: Some(p::Media {
            media: Some(p::media::Media::Poll(poll)),
        }),
        ..body(2, rev)
    }
}

fn put(db: &Storage, m: &p::Message) {
    let ops = crate::cache_projector::project_message_to_ops(ROOM, m).unwrap();
    let fence = db.capture_message_scope(USER, ROOM).unwrap();
    db.hydrate_messages_fenced(USER, ROOM, &ops, &fence)
        .unwrap();
}

fn reaction_update(m: p::Message) -> Change {
    Change::MessageReactionsChanged(p::MessageReactionsChanged { message: Some(m) })
}

fn poll_update(m: p::Message) -> Change {
    Change::PollChanged(p::PollChanged { message: Some(m) })
}

#[tokio::test]
async fn reset_withdraws_quiz_and_reactions_until_reopened_history_discloses_current_view() {
    use super::super::{benefits_tests, own_dialog_tests as gateway};
    use crate::client::cloud::Mode as SyncMode;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aggregates");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, mut server) = gateway::connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
    let mgr = reader.live_mgr().await.unwrap();
    let observer = client.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap();
    let chat = client.chat(ChatId::Room(7)).unwrap();
    let changes = [
        reaction_update(reacted(2)),
        poll_update(poll_body(2, true, &[0], false)),
    ]
    .map(|change| p::Update {
        change: Some(change),
    });
    let (result, ()) = timeout(PAGE_TIME, async {
        tokio::join!(
            Box::pin(reader.cloud_pass(&mgr, USER.into(), (0, 0))),
            async {
                server
                    .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
                    .await
                    .send(Outcome::Payload(
                        p::GetUpdateStateResponse {
                            state: Some(p::UpdateState {
                                checkpoint: b"cut".as_slice().into(),
                            }),
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
                server
                    .dialogs(None)
                    .await
                    .send(Outcome::Payload(vec![]))
                    .unwrap();
                benefits_tests::empty_inventory(&mut server).await;
                server.page(b"cut", b"next", changes.into()).await;
            }
        )
    })
    .await
    .unwrap();
    result.unwrap();
    let committed = timeout(PAGE_TIME, observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(committed.revision > before.revision);
    let initial = chat.local_poll(2).await.unwrap();
    assert_eq!(initial.poll.unwrap().options[0].correct, Some(true));
    assert_eq!(
        chat.local_reactions(1)
            .await
            .unwrap()
            .results
            .unwrap()
            .len(),
        3
    );
    let held = db.capture_message_scope(USER, ROOM).unwrap();
    let pass = Pass {
        principal: USER.into(),
        id: 99,
        incarnation: db.cache_principal_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    server.reset(&reader, &pass).await;
    assert!(chat.local_poll(2).await.unwrap().poll.is_none());
    assert!(chat.local_reactions(1).await.unwrap().results.is_none());
    let stale = crate::cache_projector::project_message_to_ops(ROOM, &reacted(99)).unwrap();
    assert!(db.history_hydration(USER, ROOM, &stale, &held).is_err());
    server.close(client).await;
    drop((chat, observer, reader, mgr, db));

    let db = open();
    let (client, mut server) = gateway::connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
    let mgr = reader.live_mgr().await.unwrap();
    let chat = client.chat(ChatId::Room(7)).unwrap();
    assert!(chat.local_poll(2).await.unwrap().poll.is_none());
    let mut status = mgr.cloud_status.subscribe();
    let head = p::Message {
        date: Some(prost_types::Timestamp {
            seconds: 42,
            nanos: 0,
        }),
        reactions: Some(p::MessageReactions {
            message_id: 1,
            ..Default::default()
        }),
        ..body(1, 3)
    };
    let target = head.target;
    timeout(PAGE_TIME, async {
        tokio::select! {
            result = Box::pin(reader.cloud_pass(&mgr, USER.into(), (0, 0))) => panic!("early end: {result:?}"),
            _ = async {
                server.dialogs(None).await.send(Outcome::Payload(p::GetDialogsResponse {
                    dialogs: vec![p::Dialog { target, top_message: 1, ..Default::default() }],
                    messages: vec![head.clone()],
                    ..Default::default()
                }.encode_to_vec())).unwrap();
                server.request(rpc::LIST_MESSAGE_CHANGES, p::ListMessageChangesRequest {
                    target, after_accept_seq: 0, limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
                }).await.send(Outcome::Payload(p::ListMessageChangesResponse {
                    last_accept_seq: 101, more_available: Some(false), ..Default::default()
                }.encode_to_vec())).unwrap();
                let history = server.request(rpc::GET_HISTORY, p::GetHistoryRequest {
                    target, limit: 100, ..Default::default()
                }).await;
                assert!(chat.local_poll(2).await.unwrap().poll.is_none());
                history.send(Outcome::Payload(p::GetHistoryResponse {
                    count: 2, more_available: Some(false), messages: vec![head, poll_body(3, true, &[], false)],
                    ..Default::default()
                }.encode_to_vec())).unwrap();
                benefits_tests::empty_inventory(&mut server).await;
                server.request(LIST_UPDATES, p::ListUpdatesRequest {
                    after_checkpoint: b"reset".as_slice().into(), limit: LIMIT,
                }).await.send(Outcome::Payload(p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::CaughtUp(p::UpdateState {
                        checkpoint: b"current".as_slice().into(),
                    })),
                }.encode_to_vec())).unwrap();
                status.wait_for(|s| s.status == Status::CaughtUp).await.unwrap();
            } => {}
        }
    }).await.unwrap();
    let late = client.subscribe_chat_revisions(42).await.unwrap();
    let revision = late.next().await.unwrap().unwrap().revision;
    let summary = chat.local_reactions(1).await.unwrap();
    let poll = chat.local_poll(2).await.unwrap();
    assert_eq!((summary.revision, poll.revision), (revision, revision));
    assert!(summary.results.unwrap().is_empty());
    let poll = poll.poll.unwrap();
    assert_eq!(poll.total_voters, Some(0));
    assert!(poll.options.iter().all(|o| o.correct.is_none()));
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(101));
    server.close(client).await;
}

#[tokio::test]
async fn engagement_offline_reads_hide_expiring_bodies_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    put(&db, &reacted(2));
    put(&db, &poll_body(1, true, &[1], false));
    let mut hidden = poll_body(2, true, &[0], true);
    hidden.message_id = 3;
    hidden.accept_seq = Some(96);
    hidden.ttl_period = 1;
    put(&db, &hidden);
    drop(db);
    let c = offline(Arc::new(open())).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(c.local_recent_reactions().await.unwrap().choices.is_none());
    assert_eq!(
        chat.local_reactions(1)
            .await
            .unwrap()
            .results
            .unwrap()
            .len(),
        3
    );
    let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
    assert_eq!(poll.options[0].correct, Some(true));
    assert_eq!(poll.options[1].correct, Some(false));
    assert!(chat.local_poll(3).await.unwrap().poll.is_none());
    assert!(chat.local_poll(4).await.unwrap().poll.is_none());
    assert!(!c.is_connected().await && c.tracked_targets().await.is_empty());
    c.close().await;
}

async fn offline(db: Arc<Storage>) -> Client {
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    );
    client.set_principal_user_id(42).await;
    client
}

#[tokio::test]
async fn quiz_denied_mismatched_and_final_votes_do_not_disclose_or_replay() {
    run(async |client, _, _, db, _, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &poll_body(1, true, &[], false));
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        let handles: Vec<_> = poll.options.into_iter().map(|o| o.handle).collect();
        assert!(chat.vote_poll(2, handles.clone()).await.is_err());
        let choice = vec![handles[0].clone()];
        let vote = |m| Outcome::Payload(p::SendVoteResponse {
            message: Some(m), ..Default::default()
        }.encode_to_vec());
        for (i, response) in [
            vote(poll_body(2, true, &[1], false)),
            vote(poll_body(2, true, &[0], false)),
        ].into_iter().enumerate() {
            let (result, ()) = tokio::join!(chat.vote_poll(2, choice.clone()), async {
                let (r, reply) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::SEND_VOTE);
                reply.send(response).unwrap();
            });
            match i {
                0 => assert!(matches!(result, Err(SendError::Conflict))),
                _ => result.unwrap(),
            }
            let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
            assert_eq!(poll.options[0].correct, (i == 1).then_some(true));
        }
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        assert!(chat.vote_poll(2, vec![poll.options[1].handle.clone()]).await.is_err());
        assert!(chat.vote_poll(2, vec![]).await.is_err());
        // A denial can retire the active socket; never require a subsequent dispatch.
        let (denied, ()) = tokio::join!(chat.close_poll(2), async {
            let (r, reply) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::CLOSE_POLL);
            reply.send(Outcome::Error(RpcError { code: 7, message: "sensitive".into() })).unwrap();
        });
        assert!(matches!(denied, Err(SendError::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }))) if !message.contains("sensitive")));
    }).await;
}

#[tokio::test]
async fn cancelled_reaction_keeps_exact_intent_and_wipe_fences_late_retry() {
    run(async |client, _, _, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &body(1, 1));
        let mut first = Box::pin(chat.replace_reactions(1, replacements(), true, true));
        let (request, held) = tokio::select! {
            _ = &mut first => panic!("completed before reply"),
            call = calls.0.recv() => call.unwrap(),
        };
        drop(first);
        let reply = || {
            Outcome::Payload(
                p::SendReactionResponse {
                    message: Some(reacted(2)),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        };
        held.send(reply()).unwrap();
        assert_eq!(count(sql, "community_intent_v1"), 1);
        let (result, ()) = tokio::join!(
            chat.replace_reactions(1, replacements(), true, true),
            async {
                let (retry, send) = calls.0.recv().await.unwrap();
                assert_eq!(request.payload, retry.payload);
                db.clear_principal(USER).unwrap();
                send.send(reply()).unwrap();
            }
        );
        assert!(result.is_err());
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    })
    .await;
}

#[tokio::test]
async fn recipient_tags_7_8_and_11_commit_once_preserving_order_and_quiz_privacy() {
    run(async |client, reader, pass, db, _, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        assert!(client
            .local_recent_reactions()
            .await
            .unwrap()
            .choices
            .is_none());
        assert!(chat.local_reactions(1).await.unwrap().results.is_none());
        assert!(chat.local_poll(2).await.unwrap().poll.is_none());
        let mut early = poll_body(2, true, &[], false);
        let Some(p::media::Media::Poll(p)) = &mut early.media.as_mut().unwrap().media else {
            unreachable!()
        };
        p.results.as_mut().unwrap().results[0].correct = Some(true);
        let mut wrong = reacted(1);
        wrong.reactions.as_mut().unwrap().message_id = 9;
        for change in [
            poll_update(early),
            reaction_update(wrong),
            poll_update(body(2, 1)),
        ] {
            let (step, ()) = tokio::join!(
                reader.update_step(pass, true),
                calls.page(vec![reaction_update(reacted(1)), change])
            );
            assert!(step.is_err());
            assert!(chat.local_reactions(1).await.unwrap().results.is_none());
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
        }
        let changes = vec![
            reaction_update(reacted(3)),
            reaction_update(body(1, 2)),
            reaction_update(reacted(3)),
            poll_update(poll_body(2, true, &[], false)),
            hint(),
        ];
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes).await;
            calls.recent().await.send(choices()).unwrap();
        });
        step.unwrap();
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        let recent = client.local_recent_reactions().await.unwrap();
        assert!(matches!(
            recent.choices.unwrap().as_slice(),
            [
                RecentReaction::Custom {
                    asset_version: u64::MAX,
                    ..
                },
                RecentReaction::Plain { .. },
                RecentReaction::Custom {
                    asset_version: 1,
                    ..
                }
            ]
        ));
        let summary = chat.local_reactions(1).await.unwrap();
        assert_eq!(summary.revision, recent.revision);
        let results = summary.results.unwrap();
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|r| r.count == 2 && r.chosen));
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        assert!(!poll.public_voters && poll.quiz && poll.can_close);
        assert!(poll.options.iter().all(|a| a.correct.is_none()));
        assert_eq!(poll.total_voters, Some(0));
        assert!(db.cached_message_ids("user:9", ROOM).unwrap().is_empty());
        assert!(db.load_journal(USER, ROOM).unwrap().is_none());
        client.set_principal_user_id(9).await;
        assert!(client.local_recent_reactions().await.is_err());
        assert!(chat.local_poll(2).await.is_err());
    })
    .await;
}

fn replacements() -> Vec<RecentReaction> {
    vec![
        RecentReaction::Plain {
            emoticon: "⭐".into(),
        },
        RecentReaction::Custom {
            custom_emoji_id: 9,
            asset_version: u64::MAX,
            emoticon: "⭐".into(),
        },
        RecentReaction::Custom {
            custom_emoji_id: 9,
            asset_version: 1,
            emoticon: "⭐".into(),
        },
    ]
}

#[tokio::test]
async fn exact_reaction_retry_survives_rollback_and_conflicts_on_changed_effects() {
    run(async |client, reader, pass, db, sql, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &body(1, 1));
        let mut duplicate = replacements();
        duplicate.push(RecentReaction::Custom { custom_emoji_id: 9, asset_version: 1, emoticon: "other".into() });
        assert!(matches!(chat.replace_reactions(1, duplicate, true, true).await, Err(SendError::InvalidRequest)));
        sql.execute_batch("CREATE TRIGGER rollback_intent BEFORE DELETE ON community_intent_v1 BEGIN SELECT RAISE(ABORT,'halt'); END;").unwrap();
        let mut frozen = None;
        for success in [false, true] {
            let (result, ()) = tokio::join!(chat.replace_reactions(1, replacements(), true, true), async {
                let (request, reply) = calls.0.recv().await.unwrap();
                assert_eq!(request.method, rpc::SEND_REACTION);
                let r = p::SendReactionRequest::decode(&*request.payload).unwrap();
                assert!(tinkle_sdk_schema::sync::session_id(&r.operation_id));
                assert_eq!((r.animate, r.save_to_recents), (Some(true), Some(true)));
                assert_eq!(r.reactions, [choice(0,None), choice(9,Some(u64::MAX)), choice(9,Some(1))]);
                assert_eq!(count(sql, "community_intent_v1"), 1);
                if let Some(original) = frozen.replace(request.payload.clone()) {
                    assert_eq!(original, request.payload);
                }
                reply.send(Outcome::Payload(p::SendReactionResponse { message: Some(reacted(2)), ..Default::default() }.encode_to_vec())).unwrap();
            });
            if !success {
                assert!(matches!(result, Err(SendError::Storage)));
                assert!(chat.local_reactions(1).await.unwrap().results.is_none());
                sql.execute_batch("DROP TRIGGER rollback_intent").unwrap();
                for (animate, save) in [(false,true),(true,false)] {
                    assert!(matches!(chat.replace_reactions(1,replacements(),animate,save).await,Err(SendError::Conflict)));
                }
            } else {
                result.unwrap();
            }
        }
        assert_eq!(count(sql, "community_intent_v1"), 0);
        assert_eq!(chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3);
        let mut empty = body(1, 3);
        empty.reactions = Some(p::MessageReactions { message_id: 1, ..Default::default() });
        let (result, ()) = tokio::join!(chat.replace_reactions(1, vec![], false, false), async {
            let (request, reply) = calls.0.recv().await.unwrap();
            let r = p::SendReactionRequest::decode(&*request.payload).unwrap();
            assert!(r.reactions.is_empty() && r.animate.is_none() && r.save_to_recents.is_none());
            reply.send(Outcome::Payload(p::SendReactionResponse { message: Some(empty), ..Default::default() }.encode_to_vec())).unwrap();
        });
        result.unwrap();
        assert!(chat.local_reactions(1).await.unwrap().results.unwrap().is_empty());
        assert_eq!(reader.position(pass).await.unwrap().checkpoint(), Some(b"cut".as_slice()));
    }).await;
}

#[tokio::test]
async fn opaque_multivote_retract_and_sender_close_are_fenced_and_local() {
    run(async |client, reader, pass, db, _, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &poll_body(1, false, &[], false));
        let mut other = poll_body(1, false, &[], false);
        other.message_id = 3;
        other.accept_seq = Some(96);
        other.from_id = 9;
        put(db, &other);
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        let a = poll.options[0].handle.clone();
        let b = poll.options[1].handle.clone();
        assert_ne!(a, b);
        assert!(chat.vote_poll(3, vec![a.clone()]).await.is_err());
        assert!(chat.close_poll(3).await.is_err());
        assert!(chat.vote_poll(2, vec![a.clone(), a.clone()]).await.is_err());
        assert!(chat.vote_poll(2, vec!["0".into()]).await.is_err());
        for rev in [2, 3] {
            let voting = rev == 2;
            let handles = if voting {
                vec![b.clone(), a.clone()]
            } else {
                vec![]
            };
            let (result, ()) = tokio::join!(chat.vote_poll(2, handles), async {
                let (request, reply) = calls.0.recv().await.unwrap();
                assert_eq!(request.method, rpc::SEND_VOTE);
                let r = p::SendVoteRequest::decode(&*request.payload).unwrap();
                if voting {
                    assert_eq!(
                        r.options.iter().map(|x| x.as_ref()).collect::<Vec<_>>(),
                        [&[0, 255], &[255, 0]]
                    );
                } else {
                    assert!(r.options.is_empty());
                }
                let m = poll_body(rev, false, if voting { &[0, 1] } else { &[] }, false);
                reply
                    .send(Outcome::Payload(
                        p::SendVoteResponse {
                            message: Some(m),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
            });
            result.unwrap();
            let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
            assert_eq!(poll.total_voters, Some(i32::from(voting)));
            assert!(poll.options.iter().all(|a| a.chosen == Some(voting)));
            assert!(chat.vote_poll(2, vec![a.clone()]).await.is_err());
        }
        let (result, ()) = tokio::join!(chat.close_poll(2), async {
            let (request, reply) = calls.0.recv().await.unwrap();
            assert_eq!(request.method, rpc::CLOSE_POLL);
            assert_eq!(
                p::ClosePollRequest::decode(&*request.payload)
                    .unwrap()
                    .message_id,
                2
            );
            reply
                .send(Outcome::Payload(
                    p::ClosePollResponse {
                        message: Some(poll_body(4, false, &[], true)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        });
        result.unwrap();
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        assert!(poll.closed && !poll.can_close);
        assert!(chat.vote_poll(2, vec![]).await.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
    })
    .await;
}
