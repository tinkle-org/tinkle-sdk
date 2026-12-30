//! Recipient pages and exact repair use different commit owners.
use super::super::super::own_dialog_tests as gateway;
use super::*;
use tinkle_sdk_storage::updates::EngagementRead;

fn mixed(reverse: bool) -> Vec<p::Update> {
    let mut changes = [
        poll_update(poll_body(3, true, &[], false)),
        reaction_update(reacted(2)),
        poll_update(poll_body(3, true, &[], false)),
        poll_update(poll_body(1, true, &[0], false)),
    ];
    if reverse {
        changes.reverse();
    }
    changes
        .into_iter()
        .map(|change| p::Update {
            change: Some(change),
        })
        .collect()
}

fn begin(db: &Storage, scope: &str) -> Pass {
    let pass = Pass {
        principal: USER.into(),
        id: 41,
        incarnation: db.cache_principal_incarnation(USER).unwrap(),
    };
    pass.begin(db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(db, scope)
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
    pass
}

#[tokio::test]
async fn reordered_duplicate_polls_and_reactions_publish_only_after_checkpoint_commit() {
    for reverse in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aggregate");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (client, mut server) = gateway::connected(db.clone()).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        let scope = reader.recipient_deployment().await.unwrap();
        let pass = begin(&db, &scope);
        let observer = client.subscribe_chat_revisions(42).await.unwrap();
        let before = observer.next().await.unwrap().unwrap().revision;
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        gateway::fail_checkpoint(&sql);
        let (failed, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", mixed(reverse))
        );
        assert!(matches!(failed, Err(TinkleError::CursorStore(_))));
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"cut"[..])
        );
        let poll = chat.local_poll(2).await.unwrap();
        let reactions = chat.local_reactions(1).await.unwrap();
        assert_eq!((poll.revision, reactions.revision), (before, before));
        assert!(poll.poll.is_none() && reactions.results.is_none());
        sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", mixed(reverse))
        );
        assert!(matches!(step, Ok(Step::Rescan)));
        let revision = timeout(PAGE_TIME, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision;
        assert!(revision > before);
        observer.stop();
        server.close(client).await;
        drop((reader, chat, db, observer, sql));

        let db = open();
        assert_eq!(
            pass.position(&db, &scope).unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
        let client = offline(db).await;
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let poll = chat.local_poll(2).await.unwrap();
        let reactions = chat.local_reactions(1).await.unwrap();
        assert_eq!((poll.revision, reactions.revision), (revision, revision));
        let poll = poll.poll.unwrap();
        assert_eq!(poll.total_voters, Some(0));
        assert!(poll.options.iter().all(|o| o.correct.is_none()));
        assert_eq!(reactions.results.unwrap().len(), 3);
        assert!(!client.is_connected().await);
        client.close().await;
    }
}

#[tokio::test]
async fn denied_aggregate_survives_waiter_cancellation_and_reopens_unknown() {
    for (id, kind) in [
        (1, EngagementRead::Reactions { recents: false }),
        (2, EngagementRead::Poll),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("denied");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (client, mut server) = gateway::connected(db.clone()).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        let scope = reader.recipient_deployment().await.unwrap();
        let pass = begin(&db, &scope);
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", mixed(false))
        );
        assert!(matches!(step, Ok(Step::Rescan)));
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let before = chat.local_reactions(1).await.unwrap();
        assert!(before.results.is_some() && chat.local_poll(2).await.unwrap().poll.is_some());
        let reserve = || {
            db.capture_dialog_scope(USER)
                .unwrap()
                .reserve_engagement_read(&db, &scope, ROOM, id, kind, || true)
                .unwrap()
        };
        let target = Some(parse_target_key(ROOM).unwrap());
        reserve();
        for stale in [true, false] {
            let job = db
                .next_engagement_refresh(USER, &scope, 0)
                .unwrap()
                .unwrap();
            let mut worker = Box::pin(reader.refresh_engagement(42, &scope, job));
            let reply = tokio::select! {
                _ = &mut worker => panic!("aggregate repair exited before the exact request"),
                reply = async {
                    if id == 1 {
                        server.request(rpc::GET_MESSAGES, p::GetMessagesRequest {
                            target, message_ids: vec![id],
                        }).await
                    } else {
                        server.request(rpc::GET_POLL_RESULTS, p::GetPollResultsRequest {
                            target, message_id: id,
                        }).await
                    }
                } => reply,
            };
            if stale {
                let serial = reserve();
                let bytes = if id == 1 {
                    p::GetMessagesResponse {
                        messages: vec![refresh::empty(4)],
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    p::GetPollResultsResponse {
                        message: Some(poll_body(4, true, &[0], true)),
                        ..Default::default()
                    }
                    .encode_to_vec()
                };
                reply.send(Outcome::Payload(bytes)).unwrap();
                assert!(timeout(PAGE_TIME, worker).await.unwrap().is_err());
                assert_eq!(
                    db.next_engagement_refresh(USER, &scope, 0)
                        .unwrap()
                        .unwrap()
                        .serial,
                    serial
                );
                assert_eq!(
                    chat.local_reactions(1).await.unwrap().revision,
                    before.revision
                );
                assert!(!chat.local_poll(2).await.unwrap().poll.unwrap().closed);
                continue;
            }
            let gate = timeout(PAGE_TIME, client.checkpoint_save.lock())
                .await
                .unwrap();
            gateway::deny(reply);
            tokio::select! {
                biased;
                _ = &mut worker => panic!("denied read finished while commit gate was held"),
                result = timeout(PAGE_TIME, async {
                    while !client.session_state.denied() {
                        tokio::task::yield_now().await;
                    }
                }) => result.unwrap(),
            }
            drop(worker);
            drop(gate);
            timeout(PAGE_TIME, async {
                while db
                    .next_engagement_refresh(USER, &scope, 0)
                    .unwrap()
                    .is_some()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        server.close(client).await;
        drop((reader, chat, db));
        let db = open();
        assert_eq!(
            pass.position(&db, &scope).unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
        let client = offline(db).await;
        let chat = client.chat(ChatId::Room(7)).unwrap();
        let reactions = chat.local_reactions(1).await.unwrap();
        let poll = chat.local_poll(2).await.unwrap();
        assert!(reactions.revision > before.revision);
        assert_eq!(reactions.revision, poll.revision);
        assert_eq!(reactions.results.is_none(), id == 1);
        assert_eq!(poll.poll.is_none(), id == 2);
        assert!(client
            .local_recent_reactions()
            .await
            .unwrap()
            .choices
            .is_none());
        assert!(!client.is_connected().await && client.tracked_targets().await.is_empty());
        client.close().await;
    }
}
