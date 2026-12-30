use super::*;

pub(super) fn empty(rev: i64) -> p::Message {
    p::Message {
        reactions: Some(p::MessageReactions {
            message_id: 1,
            ..Default::default()
        }),
        ..body(1, rev)
    }
}

#[tokio::test]
async fn removal_requires_disclosure_and_the_winning_revision_before_retiring_the_key() {
    run(async |client, _, _, db, sql, calls| {
        put(db, &reacted(4));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let mut original = None;
        for (i, message) in [body(1, 5), empty(3), empty(4), empty(5), empty(6)]
            .into_iter()
            .enumerate()
        {
            let (result, ()) =
                tokio::join!(chat.replace_reactions(1, vec![], false, false), async {
                    let (r, reply) = calls.0.recv().await.unwrap();
                    assert_eq!(r.method, rpc::SEND_REACTION);
                    if let Some(first) = original.replace(r.payload.clone()) {
                        assert_eq!(first, r.payload);
                    }
                    if i == 3 {
                        put(db, &reacted(6));
                    }
                    reply
                        .send(Outcome::Payload(
                            p::SendReactionResponse {
                                message: Some(message),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        ))
                        .unwrap();
                });
            assert!(matches!(result, Err(SendError::Conflict)));
            assert_eq!(count(sql, "community_intent_v1"), 1);
            assert_eq!(
                chat.local_reactions(1)
                    .await
                    .unwrap()
                    .results
                    .unwrap()
                    .len(),
                3
            );
        }
        assert_eq!(
            chat.local_message(1).await.unwrap().messages[0]
                .as_ref()
                .unwrap()
                .body_revision,
            Some(6)
        );
    })
    .await;
}

#[tokio::test]
async fn vote_cannot_confirm_a_stale_or_conflicting_result() {
    run(async |client, _, _, db, _, calls| {
        let chat = client.chat(ChatId::Room(7)).unwrap();
        put(db, &poll_body(4, false, &[], false));
        for rev in [3, 4, 5] {
            let handle = chat.local_poll(2).await.unwrap().poll.unwrap().options[0]
                .handle
                .clone();
            let (result, ()) = tokio::join!(chat.vote_poll(2, vec![handle]), async {
                let (r, reply) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::SEND_VOTE);
                if rev == 5 {
                    put(db, &poll_body(6, false, &[1], false));
                }
                reply
                    .send(Outcome::Payload(
                        p::SendVoteResponse {
                            message: Some(poll_body(rev, false, &[0], false)),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
            });
            assert!(matches!(result, Err(SendError::Conflict)));
            let options = chat.local_poll(2).await.unwrap().poll.unwrap().options;
            assert_eq!(options[0].chosen, Some(false));
            assert_eq!(options[1].chosen, Some(rev == 5));
        }
    })
    .await;
}

async fn drained(sql: &rusqlite::Connection) {
    while count(sql, "engagement_refresh_v1") != 0 {
        sleep(Duration::from_millis(5)).await;
    }
}

async fn answer_poll(calls: &mut Calls, message: p::Message) {
    let (r, reply) = calls.0.recv().await.unwrap();
    assert_eq!(r.method, rpc::GET_POLL_RESULTS);
    let req = p::GetPollResultsRequest::decode(&*r.payload).unwrap();
    assert_eq!((req.target, req.message_id), (message.target, 2));
    reply
        .send(Outcome::Payload(
            p::GetPollResultsResponse {
                message: Some(message),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
}

#[tokio::test]
async fn superseded_aggregate_cannot_publish_and_exact_misses_retire_stale_disclosure() {
    use tinkle_sdk_storage::updates::EngagementRead;

    run(async |client, reader, pass, db, sql, calls| {
        let changes = vec![
            reaction_update(reacted(1)),
            poll_update(poll_body(1, true, &[0], false)),
        ];
        let (step, ()) = tokio::join!(reader.update_step(pass, true), calls.page(changes));
        assert!(matches!(step, Ok(Step::Rescan)));
        let scope = reader.recipient_deployment().await.unwrap();
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let observer = client.subscribe_chat_revisions(42).await.unwrap();
        let before = observer.next().await.unwrap().unwrap();
        let reserve = |id, read| {
            db.capture_dialog_scope(USER)
                .unwrap()
                .reserve_engagement_read(db, &scope, ROOM, id, read, || true)
                .unwrap()
        };
        let next = || {
            db.next_engagement_refresh(USER, &scope, 0)
                .unwrap()
                .unwrap()
        };
        reserve(2, EngagementRead::Poll);
        let (result, serial) = tokio::join!(reader.refresh_engagement(42, &scope, next()), async {
            let (r, reply) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::GET_POLL_RESULTS);
            let serial = reserve(2, EngagementRead::Poll);
            reply
                .send(Outcome::Payload(
                    p::GetPollResultsResponse {
                        message: Some(poll_body(2, true, &[0], true)),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            serial
        });
        assert!(result.is_err());
        assert_eq!(next().serial, serial);
        assert!(!chat.local_poll(2).await.unwrap().poll.unwrap().closed);
        assert_eq!(chat.local_poll(2).await.unwrap().revision, before.revision);
        for (code, success) in [
            (crate::ErrorCode::Unavailable, false),
            (crate::ErrorCode::NotFound, true),
        ] {
            let (result, ()) = tokio::join!(reader.refresh_engagement(42, &scope, next()), async {
                let (r, reply) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::GET_POLL_RESULTS);
                reply
                    .send(Outcome::Error(RpcError {
                        code: code as i32,
                        message: String::new(),
                    }))
                    .unwrap();
            });
            assert_eq!(result.is_ok(), success);
            assert_eq!(chat.local_poll(2).await.unwrap().poll.is_none(), success);
        }
        assert!(observer.next().await.unwrap().unwrap().revision > before.revision);
        assert!(chat.local_reactions(1).await.unwrap().results.is_some());
        reserve(1, EngagementRead::Reactions { recents: false });
        let (result, ()) = tokio::join!(reader.refresh_engagement(42, &scope, next()), async {
            let (r, reply) = calls.0.recv().await.unwrap();
            assert_eq!(r.method, rpc::GET_MESSAGES);
            assert_eq!(
                p::GetMessagesRequest::decode(&*r.payload)
                    .unwrap()
                    .message_ids,
                [1]
            );
            reply.send(Outcome::Payload(vec![])).unwrap();
        });
        result.unwrap();
        assert!(chat.local_reactions(1).await.unwrap().results.is_none());
        assert_eq!(count(sql, "engagement_refresh_v1"), 0);
        assert_eq!(count(sql, "message_tombstones"), 0);
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
}

#[tokio::test]
async fn production_supervisor_fills_missing_poll_and_repairs_changed_aggregate() {
    run(async |client, reader, _, db, sql, calls| {
        let mut m = poll_body(1, true, &[], false);
        let Some(p::media::Media::Poll(p)) = &mut m.media.as_mut().unwrap().media else {
            unreachable!()
        };
        p.results = None;
        put(db, &m);
        sql.execute("DELETE FROM recipient_updates_v1", []).unwrap();
        client.start(vec![]).await.unwrap();
        answer_poll(calls, poll_body(1, true, &[], false)).await;
        drained(sql).await;
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        assert_eq!(poll.total_voters, Some(0));
        assert!(poll.options.iter().all(|o| o.correct.is_none()));
        let change = Change::MessageChanged(p::MessageChanged {
            target: m.target,
            message_id: 2,
            body_revision: 2,
            change_kind: p::TargetChangeKind::Poll as i32,
            ..Default::default()
        });
        reader
            .engagement_hints(
                42,
                &db.capture_dialog_scope(USER).unwrap(),
                &[p::Update {
                    change: Some(change),
                }],
            )
            .await
            .unwrap();
        answer_poll(calls, poll_body(2, true, &[1], false)).await;
        drained(sql).await;
        let poll = chat.local_poll(2).await.unwrap().poll.unwrap();
        assert_eq!(poll.options[1].correct, Some(false));
        assert_eq!(poll.total_voters, Some(1));
        assert_eq!(count(sql, "recipient_updates_v1"), 0);
    })
    .await;
}

#[tokio::test]
async fn live_tag_11_and_saved_choices_refresh_without_progress_and_survive_reopen() {
    run(async |client, reader, _, db, sql, calls| {
        sql.execute("DELETE FROM recipient_updates_v1", []).unwrap();
        put(db, &body(1, 1));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let (result, ()) = tokio::join!(
            chat.replace_reactions(1, replacements(), true, true),
            async {
                let (r, reply) = calls.0.recv().await.unwrap();
                assert_eq!(r.method, rpc::SEND_REACTION);
                reply
                    .send(Outcome::Payload(
                        p::SendReactionResponse {
                            message: Some(reacted(2)),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
            }
        );
        result.unwrap();
        assert_eq!(count(sql, "engagement_refresh_v1"), 1);
        // Retire the body before supervisor startup: recents are independent of reactor lists.
        put(db, &body(1, 3));
        client.start(vec![]).await.unwrap();
        calls.recent().await.send(Outcome::Payload(vec![])).unwrap();
        drained(sql).await;
        assert!(client
            .local_recent_reactions()
            .await
            .unwrap()
            .choices
            .unwrap()
            .is_empty());
        let mgr = reader.live_mgr().await.unwrap();
        let hints = [
            p::Update {
                change: Some(hint()),
            },
            p::Update {
                change: Some(hint()),
            },
        ];
        reader
            .apply_message_updates(reader.message_update_scope().await.unwrap(), &hints, &mgr)
            .await;
        calls.recent().await.send(choices()).unwrap();
        drained(sql).await;
        assert_eq!(count(sql, "recipient_updates_v1"), 0);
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
        let items = offline
            .local_recent_reactions()
            .await
            .unwrap()
            .choices
            .unwrap();
        assert!(matches!(
            items.as_slice(),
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
        assert!(!offline.is_connected().await);
    })
    .await;
}
