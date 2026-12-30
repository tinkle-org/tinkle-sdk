use super::super::own_dialog_tests::{connected, deny, fail_checkpoint};
use super::*;
use crate::{chats::LocalCoverage, ChatId};
use tinkle_sdk_schema::methods::messagesservice as rpc;

#[path = "unread_command_tests.rs"]
mod commands;
#[path = "thread_read_delivery_tests.rs"]
mod delivery;

#[tokio::test]
async fn unread_denial_survives_cancelled_supervision_and_offline_reopen() {
    for method in [rpc::GET_UNREAD_MENTIONS, rpc::GET_UNREAD_REACTIONS] {
        deny_chat_list(method).await;
    }
}

fn reactions(root: Option<i64>) -> Change {
    Change::UnreadReactionsChanged(p::UnreadReactionsChanged {
        target: target(DM),
        thread_root_id: root,
    })
}

async fn populate_chat_lists(f: &mut Fixture, id: i64) {
    let serve = async {
        for method in [rpc::GET_UNREAD_MENTIONS, rpc::GET_UNREAD_REACTIONS] {
            let member = body(DM, id, 1);
            lists::unread_page(&mut f.calls, method, None, 0, 1, vec![member.clone()]).await;
            lists::unread_page(&mut f.calls, method, None, id, 1, vec![]).await;
            bodies(&mut f.calls, DM, &[id], vec![member]).await;
        }
        drained(&f.sql).await;
    };
    tokio::select! {
        _ = f.client.supervise_chat_lists() => panic!("supervisor exited before publication"),
        result = timeout(PAGE_TIME, serve) => result.unwrap(),
    }
}

async fn deny_chat_list(method: &str) {
    let mut f = Fixture::new().await;
    let changes = vec![mention(None).change.unwrap(), reactions(None)];
    assert!(matches!(
        f.step(changes, async |_| {}).await,
        Ok(Step::Rescan)
    ));
    populate_chat_lists(&mut f, REPLY).await;
    let pass = f.pass.clone();
    let dir = f.close().await;
    let path = dir.path().join("threads.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, mut server) = connected(db.clone()).await;
    let deployment = client.recipient_deployment().await.unwrap();
    let chat = client.chat(ChatId::User(7)).unwrap();
    let before = chat.local_unread_mentions(None, 1).await.unwrap();
    assert_eq!(before.messages[0].message_id, REPLY);
    assert_eq!(
        chat.local_unread_reactions(None, 1).await.unwrap().messages[0].message_id,
        REPLY
    );
    let denied_mentions = method == rpc::GET_UNREAD_MENTIONS;
    let update = if denied_mentions {
        mention(None)
    } else {
        p::Update {
            change: Some(reactions(None)),
        }
    };
    let reader = client.own_dialog_scope(42).await.unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, false),
        server.page(b"next", b"last", vec![update.clone(), update])
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    drop(reader);
    let mut worker = Box::pin(client.supervise_chat_lists());
    let reply = tokio::select! {
        _ = &mut worker => panic!("supervisor exited before repair"),
        held = async {
            if denied_mentions {
                server.request(method, p::GetUnreadMentionsRequest {
                    target: target(DM), limit: 32, ..Default::default()
                }).await
            } else {
                server.request(method, p::GetUnreadReactionsRequest {
                    target: target(DM), limit: 32, ..Default::default()
                }).await
            }
        } => held,
    };
    // Keep polling siblings that may already be queued ahead of this lock.
    let held = tokio::select! {
        _ = &mut worker => panic!("supervisor exited before lock"),
        gate = timeout(PAGE_TIME, client.checkpoint_save.lock()) => gate.expect("commit lock"),
    };
    deny(reply);
    tokio::select! {
        _ = &mut worker => panic!("supervisor exited before denial"),
        result = timeout(PAGE_TIME, async {
            while !client.session_state.denied() { tokio::task::yield_now().await; }
        }) => result.unwrap(),
    }
    // Losing the supervisor's select race must not cancel the queued negative.
    drop(worker);
    assert!(db
        .next_unread_repair(USER, &deployment, 0)
        .unwrap()
        .is_some());
    drop(held);
    timeout(PAGE_TIME, async {
        while db
            .next_unread_repair(USER, &deployment, 0)
            .unwrap()
            .is_some()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    timeout(PAGE_TIME, server.close(client))
        .await
        .expect("gateway shutdown");
    drop(chat);
    drop(db);

    let db = open();
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"last".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    assert_eq!(db.load_journal(USER, DM).unwrap(), None);
    let config = support::config("127.0.0.1:1".parse().unwrap());
    let offline = Client::new_sqlite(config, Fixture::returning(), db);
    offline.set_principal_user_id(42).await;
    let chat = offline.chat(ChatId::User(7)).unwrap();
    let mentions = chat.local_unread_mentions(None, 1).await.unwrap();
    let reactions = chat.local_unread_reactions(None, 1).await.unwrap();
    let (after, other) = if denied_mentions {
        (mentions, reactions)
    } else {
        (reactions, mentions)
    };
    assert!(after.revision > before.revision);
    assert_eq!(
        (after.coverage, after.total_count),
        (LocalCoverage::Unknown, None)
    );
    assert!(after.messages.is_empty());
    assert_eq!(other.total_count, Some(1));
    assert_eq!(other.messages[0].message_id, REPLY);
    timeout(PAGE_TIME, offline.close())
        .await
        .expect("offline shutdown");
}

fn mention(root: Option<i64>) -> p::Update {
    p::Update {
        change: Some(Change::UnreadMentionsChanged(p::UnreadMentionsChanged {
            target: target(DM),
            thread_root_id: root,
        })),
    }
}

#[tokio::test]
async fn recipient_denied_thread_reads_leave_no_partial_markers_or_membership() {
    deny_thread_reads(false).await;
}

#[tokio::test]
async fn recipient_denied_populated_thread_reopens_unknown_without_losing_messages() {
    deny_thread_reads(true).await;
}

async fn deny_thread_reads(populated: bool) {
    for method in [
        LIST_THREAD_MESSAGES,
        rpc::GET_UNREAD_MENTIONS,
        rpc::GET_UNREAD_REACTIONS,
        GET_MESSAGES,
    ] {
        let mut f = Fixture::new().await;
        let cut = if populated {
            delivery::publish(&mut f, Some(ROOT), b"cut", b"next", REPLY, false).await;
            b"next".as_slice()
        } else {
            f.seed(&[body(DM, ROOT, 1)]);
            b"cut".as_slice()
        };
        let pass = f.pass.clone();
        let dir = f.close().await;
        let path = dir.path().join("threads.sqlite");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, mut server) = connected(db.clone()).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        let deployment = reader.recipient_deployment().await.unwrap();
        let before = delivery::check(&client, Some(ROOT), populated.then_some(REPLY)).await;
        let update = |change| p::Update {
            change: Some(change),
        };
        let updates = vec![
            update(read(DM, p::ReadScope::Inbox)),
            update(read(DM, p::ReadScope::Outbox)),
            mention(Some(ROOT)),
            update(reactions(Some(ROOT))),
        ];
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(cut, b"denied", updates).await;
            let request = p::ListThreadMessagesRequest {
                target: target(DM),
                message_id: ROOT,
                limit: 32,
                ..Default::default()
            };
            let reply = server.request(LIST_THREAD_MESSAGES, request).await;
            if method == LIST_THREAD_MESSAGES {
                return deny(reply);
            }
            let mut page = listed(DM);
            page.messages.clear();
            reply.send(Outcome::Payload(page.encode_to_vec())).unwrap();
            let mentions = p::GetUnreadMentionsRequest {
                target: target(DM),
                thread_root_id: Some(ROOT),
                limit: 32,
                ..Default::default()
            };
            let reply = server.request(rpc::GET_UNREAD_MENTIONS, mentions).await;
            if method == rpc::GET_UNREAD_MENTIONS {
                return deny(reply);
            }
            reply.send(Outcome::Payload(vec![])).unwrap();
            let reactions = p::GetUnreadReactionsRequest {
                target: target(DM),
                thread_root_id: Some(ROOT),
                limit: 32,
                ..Default::default()
            };
            let reply = server.request(rpc::GET_UNREAD_REACTIONS, reactions).await;
            if method == rpc::GET_UNREAD_REACTIONS {
                return deny(reply);
            }
            reply.send(Outcome::Payload(vec![])).unwrap();
            let exact = p::GetMessagesRequest {
                target: target(DM),
                message_ids: vec![ROOT, REPLY],
            };
            deny(server.request(GET_MESSAGES, exact).await);
        });
        assert!(step.is_err());
        assert!(client.session_state.denied());
        let position = pass.position(&db, &deployment).unwrap();
        assert_eq!(position.checkpoint(), Some(cut));
        assert!(position.pending() == Pending::None);
        server.close(client).await;
        drop((reader, db));

        if populated {
            let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
            assert_eq!(
                pass.position(&db, &deployment).unwrap().checkpoint(),
                Some(cut)
            );
            assert_eq!(db.cached_message_ids(USER, DM).unwrap(), [ROOT, REPLY]);
            assert_eq!(db.load_journal(USER, DM).unwrap(), None);
            let config = support::config("127.0.0.1:1".parse().unwrap());
            let offline = Client::new_sqlite(config, Fixture::returning(), db);
            offline.set_principal_user_id(42).await;
            assert!(delivery::check(&offline, Some(ROOT), None).await > before);
            assert!(!offline.is_connected().await && offline.tracked_targets().await.is_empty());
            offline.close().await;
            continue;
        }
        let f = Fixture::open(dir, 42).await;
        f.checkpoint(cut).await;
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let thread = chat.thread(ROOT).unwrap();
        let state = thread.local_read_state().await.unwrap();
        assert_eq!(
            (state.read_inbox_max_id, state.read_outbox_max_id),
            (None, None)
        );
        for page in [
            thread.local_unread_mentions(None, 1).await.unwrap(),
            thread.local_unread_reactions(None, 1).await.unwrap(),
        ] {
            assert_eq!(
                (page.coverage, page.total_count),
                (LocalCoverage::Unknown, None)
            );
        }
        assert_eq!(
            chat.local_messages(1).await.unwrap().messages[0].message_id,
            ROOT
        );
        assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
        f.close().await;
    }
}

#[tokio::test]
async fn recipient_chat_and_thread_reads_roll_back_together_then_reopen_separately() {
    let mut f = Fixture::new().await;
    let mut changes = vec![
        read(DM, p::ReadScope::Inbox),
        read(DM, p::ReadScope::Outbox),
        mention(None).change.unwrap(),
        reactions(None),
    ];
    for scope in [p::ReadScope::Outbox, p::ReadScope::Inbox] {
        changes.push(Change::ReadStateChanged(p::ReadStateChanged {
            target: target(DM),
            scope: scope as i32,
            max_message_id: 123,
            unread_count: Some(99),
            thread_root_id: None,
        }));
    }
    let repair = async |calls: &mut Calls| {
        list(calls, DM, listed(DM)).await;
        bodies(
            calls,
            DM,
            &[ROOT, REPLY],
            vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
        )
        .await;
    };
    fail_checkpoint(&f.sql);
    assert!(matches!(
        f.step(changes.clone(), repair).await,
        Err(TinkleError::CursorStore(_))
    ));
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    f.sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    let mut f = Fixture::open(f.close().await, 42).await;
    f.checkpoint(b"cut").await;
    assert!(matches!(f.step(changes, repair).await, Ok(Step::Rescan)));
    let pass = f.pass.clone();
    let dir = f.close().await;
    let path = dir.path().join("threads.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, mut server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let chat = client.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(ROOT).unwrap();
    let state = thread.local_read_state().await.unwrap();
    assert_eq!(
        (state.read_inbox_max_id, state.read_outbox_max_id),
        (Some(0), Some(REPLY))
    );
    assert_eq!(state.read_outbox_accept_seq, Some(5));
    assert_eq!(state.unread_count, None);
    let state = chat.local_read_state().await.unwrap();
    assert_eq!(
        (state.read_inbox_max_id, state.read_outbox_max_id),
        (None, None)
    );
    assert_eq!(
        (state.unread_mention_count, state.unread_reaction_count),
        (None, None)
    );
    let g = client.session_generation().unwrap();
    let (scan, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        deny(server.dialogs(None).await);
    });
    assert!(scan.is_err());
    assert!(client.session_state.denied());
    assert!(chat.local_read_state().await.is_err());
    assert!(thread.local_read_state().await.is_err());
    server.close(client).await;
    drop((chat, thread, reader, g, db));

    let db = open();
    let (client, mut server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    let deployment = reader.recipient_deployment().await.unwrap();
    let pending = || {
        let mut after = 0;
        let mut kinds = HashSet::new();
        while let Some(job) = db.next_unread_repair(USER, &deployment, after).unwrap() {
            assert_eq!(job.request().target, DM);
            assert_eq!(job.request().root, None);
            assert!(kinds.insert(job.request().kind));
            after = job.id();
        }
        kinds
    };
    use tinkle_sdk_storage::unread::Kind::{Markers, Mentions, Reactions};
    assert_eq!(pending(), HashSet::from([Markers, Mentions, Reactions]));
    let g = client.session_generation().unwrap();
    let dialog = p::Dialog {
        target: target(DM),
        top_message: REPLY,
        read_inbox_max_id: REPLY,
        read_outbox_max_id: Some(0),
        unread_count: 2,
        ..Default::default()
    };
    let (scan, ()) = tokio::join!(
        reader.repair_dialogs(&g, 42, g.dialogs.revision()),
        server.readback(&dialog)
    );
    scan.unwrap();
    assert_eq!(pending(), HashSet::from([Mentions, Reactions]));
    let chat = client.chat(ChatId::User(7)).unwrap();
    let state = chat.local_read_state().await.unwrap();
    assert_eq!(
        (state.read_inbox_max_id, state.read_outbox_max_id),
        (Some(REPLY), Some(0))
    );
    assert_eq!(state.read_inbox_accept_seq, Some(5));
    assert_eq!(state.unread_count, Some(2));
    let state = chat.thread(ROOT).unwrap().local_read_state().await.unwrap();
    assert_eq!(
        (state.read_inbox_max_id, state.read_outbox_max_id),
        (Some(0), Some(REPLY))
    );
    assert_eq!(state.unread_count, None);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    assert_eq!(db.load_journal(USER, DM).unwrap(), None);
    server.reset(&reader, &pass).await;
    let cleared = chat.local_read_state().await.unwrap();
    assert_eq!(cleared.read_inbox_max_id, None);
    assert_eq!(cleared.unread_count, None);
    let thread = chat.thread(ROOT).unwrap();
    assert_eq!(
        thread.local_read_state().await.unwrap().read_outbox_max_id,
        None
    );
    server.close(client).await;
}

#[tokio::test]
async fn reservation_failure_blocks_dispatch_and_finalizer_rearms_only_original_scope() {
    use crate::own_dialog::Command;
    for case in ["cancel", "retire", "wipe", "legacy"] {
        let mut f = Fixture::new().await;
        f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 1)]);
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let thread = chat.thread(ROOT).unwrap();
        f.sql
            .execute_batch(
                "CREATE TRIGGER fail_reservation BEFORE INSERT ON unread_work
            BEGIN SELECT RAISE(ABORT,'injected'); END;",
            )
            .unwrap();
        assert!(matches!(
            thread.read_through(REPLY).await,
            Err(TinkleError::CursorStore(_))
        ));
        if case == "legacy" {
            for command in [
                Command::History { message_id: REPLY },
                Command::Mentions,
                Command::Reactions,
            ] {
                assert!(matches!(
                    f.client
                        .own_dialog_command(42, target(DM).unwrap(), command)
                        .await,
                    Err(TinkleError::CursorStore(_))
                ));
            }
        }
        assert!(f.calls.try_recv().is_err());
        f.sql
            .execute_batch("DROP TRIGGER fail_reservation")
            .unwrap();
        let deployment = f.reader.recipient_deployment().await.unwrap();
        let pending = || {
            f.sql
                .query_row(
                    "SELECT count(*) FROM unread_work WHERE principal=? AND deployment=?
            AND target=? AND root=? AND kind='markers'",
                    (USER, &deployment, DM, ROOT),
                    |r| r.get::<_, i64>(0),
                )
                .unwrap()
        };
        let client = f.client.clone();
        let mut command = Box::pin(async {
            if case == "legacy" {
                client
                    .own_dialog_command(
                        42,
                        target(DM).unwrap(),
                        Command::Thread {
                            root: ROOT,
                            message_id: REPLY,
                        },
                    )
                    .await
                    .map(|_| ())
            } else {
                thread.read_through(REPLY).await.map(|_| ())
            }
        });
        let (_, reply) = tokio::select! {
            result = &mut command => panic!("early result: {result:?}"),
            call = receive(&mut f.calls,rpc::READ_THREAD) => call,
        };
        assert_eq!(pending(), 1);
        // A competing scan can finish before the server has applied the command.
        assert_eq!(f.sql.execute("DELETE FROM unread_work", []).unwrap(), 1);
        let generation = f.client.session_generation().unwrap();
        if case == "wipe" {
            f.db.clear_principal(USER).unwrap();
            reply.send(vec![]).unwrap();
            assert!(command.await.is_err());
            assert_eq!(pending(), 0);
        } else {
            if case == "retire" {
                generation.closed.cancel();
            } else {
                drop(command);
            }
            timeout(Duration::from_secs(2), async {
                while pending() == 0 {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(pending(), 1);
            let _ = reply.send(vec![]);
        }
        if case != "wipe" {
            let cut: Vec<u8> = f.sql.query_row(
                "SELECT checkpoint FROM recipient_updates_v1 WHERE principal=? AND deployment=?",
                (USER, &deployment), |row| row.get(0),
            ).unwrap();
            assert_eq!(cut, b"cut");
        }
        f.close().await;
    }
}

#[tokio::test]
async fn cold_foreground_discovers_positive_chat_membership_without_an_observer() {
    use tinkle_sdk_schema::methods::{boostsservice, helpservice, paymentsservice};
    let mut f = Fixture::new().await;
    f.client.start(vec![]).await.unwrap();
    assert!(timeout(Duration::from_millis(150), f.calls.recv())
        .await
        .is_err());
    f.client.start_foreground_sync().await.unwrap();
    let mut dialogs = 0;
    let mut inventory = [
        paymentsservice::GET_MY_ENTITLEMENTS,
        boostsservice::GET_MY_BOOSTS,
    ]
    .into_iter();
    let mut first_mentions = None;
    // The independent slot reader starts with foreground sync, not with the
    // first unread observer. Drain its exact pair before the next mention page.
    while first_mentions.is_none() || inventory.len() != 0 {
        let (r, tx) = timeout(Duration::from_secs(5), f.calls.recv())
            .await
            .unwrap()
            .unwrap();
        let bytes = match r.method.as_str() {
            helpservice::GET_CONFIG | helpservice::GET_APP_CONFIG => vec![],
            paymentsservice::GET_MY_ENTITLEMENTS | boostsservice::GET_MY_BOOSTS => {
                assert_eq!(inventory.next(), Some(r.method.as_str()));
                crate::client::cloud::empty_inventory_reply(&r.method, &r.payload).unwrap()
            }
            rpc::GET_DIALOGS => {
                dialogs += 1;
                assert_eq!(dialogs, 1);
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target: target(DM),
                        top_message: REPLY,
                        unread_mention_count: Some(1),
                        unread_reaction_count: Some(0),
                        ..Default::default()
                    }],
                    messages: vec![body(DM, REPLY, 1)],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::LIST_MESSAGE_CHANGES => p::ListMessageChangesResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::GET_HISTORY => p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::GET_UNREAD_MENTIONS => {
                assert_eq!(
                    p::GetUnreadMentionsRequest::decode(&*r.payload).unwrap(),
                    p::GetUnreadMentionsRequest {
                        target: target(DM),
                        limit: 32,
                        ..Default::default()
                    }
                );
                assert!(first_mentions.replace(tx).is_none());
                continue;
            }
            other => panic!("unexpected {other}"),
        };
        tx.send(bytes).unwrap();
    }
    first_mentions
        .unwrap()
        .send(
            p::GetUnreadMentionsResponse {
                count: 1,
                messages: vec![body(DM, REPLY, 1)],
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    mentions(&mut f.calls, None, REPLY, 1, vec![]).await;
    bodies(&mut f.calls, DM, &[REPLY], vec![body(DM, REPLY, 1)]).await;
    drained(&f.sql).await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    assert_eq!(
        chat.local_unread_mentions(None, 1).await.unwrap().messages[0].message_id,
        REPLY
    );
    assert_eq!(
        chat.local_read_state().await.unwrap().unread_reaction_count,
        Some(0)
    );
    f.close().await;
}

#[tokio::test]
async fn dialog_repair_uses_absolute_counts_and_known_empty_outbox() {
    let mut f = Fixture::new().await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    assert_eq!(chat.local_read_state().await.unwrap().unread_count, None);
    let Change::ReadStateChanged(mut hint) = read(DM, p::ReadScope::Inbox) else {
        unreachable!()
    };
    hint.thread_root_id = None;
    let changes = vec![
        Change::ReadStateChanged(hint),
        Change::UnreadReactionsChanged(p::UnreadReactionsChanged {
            target: target(DM),
            thread_root_id: None,
        }),
    ];
    assert!(matches!(
        f.step(changes, async |_| {}).await,
        Ok(Step::Rescan)
    ));
    let generation = f.client.session_generation().unwrap();
    let mut scan = DialogScan::default();
    let (result, ()) = tokio::join!(
        f.reader
            .load_dialogs_at_revision(&mut scan, 100, None, generation.dialogs.revision()),
        async {
            let (_, tx) = receive(&mut f.calls, rpc::GET_DIALOGS).await;
            tx.send(
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target: target(DM),
                        top_message: REPLY,
                        read_inbox_max_id: REPLY,
                        read_outbox_max_id: Some(0),
                        unread_count: 2,
                        unread_reaction_count: Some(0),
                        ..Default::default()
                    }],
                    messages: vec![body(DM, REPLY, 1)],
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        }
    );
    result.unwrap();
    let state = chat.local_read_state().await.unwrap();
    assert_eq!(
        (state.read_inbox_max_id, state.read_inbox_accept_seq),
        (Some(REPLY), Some(5))
    );
    assert_eq!(
        (state.read_outbox_max_id, state.unread_count),
        (Some(0), Some(2))
    );
    assert_eq!(
        (state.unread_mention_count, state.unread_reaction_count),
        (None, Some(0))
    );
    // Start a new generation: only the outstanding list, not the satisfied
    // dialog hint from the prior generation, should survive.
    let mut f = Fixture::open(f.close().await, 42).await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    f.client.start(vec![]).await.unwrap();
    let (r, tx) = receive(&mut f.calls, rpc::GET_UNREAD_REACTIONS).await;
    assert_eq!(
        p::GetUnreadReactionsRequest::decode(&*r.payload).unwrap(),
        p::GetUnreadReactionsRequest {
            target: target(DM),
            limit: 32,
            ..Default::default()
        }
    );
    tx.send(vec![]).unwrap();
    drained(&f.sql).await;
    assert_eq!(
        chat.local_unread_reactions(None, 1)
            .await
            .unwrap()
            .total_count,
        Some(0)
    );
    assert_eq!(
        chat.local_unread_mentions(None, 1)
            .await
            .unwrap()
            .total_count,
        None
    );
    assert!(crate::chats::validate_read_state(&p::Dialog {
        target: target(ROOM),
        read_outbox_max_id: Some(0),
        ..Default::default()
    })
    .is_err());
    f.close().await;
}

#[tokio::test]
async fn changed_thread_coalesces_with_direction_and_invalid_membership_cannot_publish() {
    let mut f = Fixture::new().await;
    let entries = [
        p::Update {
            change: Some(changed(DM)),
        },
        p::Update {
            change: Some(read(DM, p::ReadScope::Inbox)),
        },
    ];
    let mgr = f.reader.live_mgr().await.unwrap();
    f.reader
        .apply_message_updates(
            f.reader.message_update_scope().await.unwrap(),
            &entries,
            &mgr,
        )
        .await;
    f.client.start(vec![]).await.unwrap();
    list_page(&mut f.calls, DM, None, listed(DM)).await;
    bodies(
        &mut f.calls,
        DM,
        &[ROOT, REPLY],
        vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
    )
    .await;
    drained(&f.sql).await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let state = chat.thread(ROOT).unwrap().local_read_state().await.unwrap();
    assert_eq!(state.read_inbox_max_id, Some(0));
    assert_eq!(state.unread_count, None);
    f.reader
        .apply_message_updates(
            f.reader.message_update_scope().await.unwrap(),
            &[mention(None)],
            &mgr,
        )
        .await;
    mentions(&mut f.calls, None, 0, 1, vec![body(ROOM, 8, 1)]).await;
    assert!(timeout(Duration::from_millis(100), f.calls.recv())
        .await
        .is_err());
    assert_eq!(
        chat.local_unread_mentions(None, 2).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    f.checkpoint(b"cut").await;
    f.close().await;
}

async fn receive(calls: &mut Calls, method: &str) -> (RpcRequest, oneshot::Sender<Vec<u8>>) {
    let (r, tx) = timeout(Duration::from_secs(3), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.method, method);
    (r, tx)
}

#[tokio::test]
async fn explicit_commands_have_distinct_routes_and_never_infer_zero() {
    let mut f = Fixture::new().await;
    f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 1)]);
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(ROOT).unwrap();
    assert!(thread.read_through(ROOT).await.is_err());
    assert!(thread.read_through(123).await.is_err());
    assert!(chat.read_through(0).await.is_err());
    assert_eq!(thread.local_read_state().await.unwrap().unread_count, None);
    assert_eq!(
        chat.local_unread_mentions(None, 2).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    assert!(chat.local_unread_reactions(None, 101).await.is_err());
    assert!(f.calls.try_recv().is_err());
    let success = p::ReadMentionsResponse {
        success: true,
        ..Default::default()
    }
    .encode_to_vec();
    let target = target(DM);
    macro_rules! command {
        ($op:expr,$method:expr,$req:expr,$ok:expr) => {{
            let (result, ()) = tokio::join!($op, async {
                let (r, tx) = receive(&mut f.calls, $method).await;
                assert_eq!(r.payload, $req.encode_to_vec());
                tx.send(if $ok { success.clone() } else { Vec::new() })
                    .unwrap();
            });
            assert_eq!(result.unwrap(), $ok);
        }};
    }
    command!(
        chat.read_through(ROOT),
        rpc::MARK_HISTORY_READ,
        p::MarkHistoryReadRequest {
            target,
            max_id: ROOT
        },
        true
    );
    command!(
        thread.read_through(REPLY),
        rpc::READ_THREAD,
        p::ReadThreadRequest {
            target,
            thread_root_id: ROOT,
            read_max_id: REPLY
        },
        true
    );
    command!(
        chat.acknowledge_mentions(),
        rpc::READ_MENTIONS,
        p::ReadMentionsRequest {
            target,
            thread_root_id: None
        },
        true
    );
    command!(
        thread.acknowledge_mentions(),
        rpc::READ_MENTIONS,
        p::ReadMentionsRequest {
            target,
            thread_root_id: Some(ROOT)
        },
        true
    );
    command!(
        chat.acknowledge_reactions(),
        rpc::READ_REACTIONS,
        p::ReadReactionsRequest {
            target,
            thread_root_id: None
        },
        false
    );
    command!(
        thread.acknowledge_reactions(),
        rpc::READ_REACTIONS,
        p::ReadReactionsRequest {
            target,
            thread_root_id: Some(ROOT)
        },
        true
    );
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        6,
        "even a rejected command reserves only a read, not an optimistic acknowledgment"
    );
    assert_eq!(
        thread.local_read_state().await.unwrap().read_inbox_max_id,
        None
    );
    assert_eq!(
        chat.local_unread_mentions(None, 5)
            .await
            .unwrap()
            .total_count,
        None
    );
    f.checkpoint(b"cut").await;
    f.close().await;
}

async fn mentions(
    calls: &mut Calls,
    root: Option<i64>,
    offset_id: i64,
    count: i32,
    messages: Vec<p::Message>,
) {
    let (r, tx) = receive(calls, rpc::GET_UNREAD_MENTIONS).await;
    assert_eq!(
        p::GetUnreadMentionsRequest::decode(&*r.payload).unwrap(),
        p::GetUnreadMentionsRequest {
            target: target(DM),
            thread_root_id: root,
            offset_id,
            limit: 32,
            ..Default::default()
        }
    );
    tx.send(
        p::GetUnreadMentionsResponse {
            count,
            messages,
            ..Default::default()
        }
        .encode_to_vec(),
    )
    .unwrap();
}

async fn drained(sql: &rusqlite::Connection) {
    timeout(Duration::from_secs(2), async {
        while sql
            .query_row("SELECT count(*) FROM unread_work", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            > 0
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn supervisor_repairs_after_restart_and_pages_are_scoped_offline() {
    let mut f = Fixture::new().await;
    let update = mention(None);
    let result = f
        .step(
            vec![update.change.clone().unwrap(), update.change.unwrap()],
            async |_| {},
        )
        .await;
    assert!(matches!(result, Ok(Step::Rescan)));
    let mut f = Fixture::open(f.close().await, 42).await;
    let recent = body(DM, 8, 1);
    let old = body(DM, REPLY, 1);
    f.client.start(vec![]).await.unwrap();
    mentions(&mut f.calls, None, 0, 2, vec![recent.clone()]).await;
    mentions(&mut f.calls, None, 8, 2, vec![old.clone()]).await;
    mentions(&mut f.calls, None, REPLY, 2, vec![]).await;
    bodies(&mut f.calls, DM, &[8, REPLY], vec![old, recent]).await;
    drained(&f.sql).await;
    f.checkpoint(b"next").await;
    let f = Fixture::open(f.close().await, 43).await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let page = chat.local_unread_mentions(None, 1).await.unwrap();
    assert_eq!(page.coverage, LocalCoverage::Complete);
    assert_eq!(page.total_count, Some(2));
    assert_eq!(page.messages[0].message_id, 8);
    assert!(page.older.as_ref().unwrap().starts_with("local:"));
    assert!(chat
        .local_unread_reactions(page.older.clone(), 1)
        .await
        .is_err());
    assert!(chat
        .thread(ROOT)
        .unwrap()
        .local_unread_mentions(page.older.clone(), 1)
        .await
        .is_err());
    let next = chat
        .local_unread_mentions(page.older.clone(), 1)
        .await
        .unwrap();
    assert_eq!(next.messages[0].message_id, REPLY);
    assert!(next.older.is_none());
    assert_eq!(
        chat.local_read_state().await.unwrap().unread_mention_count,
        Some(2)
    );
    assert_eq!(
        chat.local_read_state().await.unwrap().unread_reaction_count,
        None
    );
    f.db.clear_principal(USER).unwrap();
    assert!(chat.local_unread_mentions(page.older, 1).await.is_err());
    assert_eq!(
        chat.local_unread_mentions(None, 1).await.unwrap().coverage,
        LocalCoverage::Unknown
    );
    f.close().await;
}

#[tokio::test]
async fn unordered_thread_hints_never_assign_counts_or_markers_by_arrival() {
    let mut f = Fixture::new().await;
    let proof = f.reader.message_update_scope().await.unwrap();
    let mgr = f.reader.live_mgr().await.unwrap();
    let entries = [
        mention(Some(ROOT)),
        mention(Some(ROOT)),
        p::Update {
            change: Some(read(ROOM, p::ReadScope::Outbox)),
        },
    ];
    f.reader.apply_message_updates(proof, &entries, &mgr).await;
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM unread_work", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    f.client.start(vec![]).await.unwrap();
    list_page(&mut f.calls, DM, None, listed(DM)).await;
    mentions(&mut f.calls, Some(ROOT), 0, 0, vec![]).await;
    bodies(
        &mut f.calls,
        DM,
        &[ROOT, REPLY],
        vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
    )
    .await;
    drained(&f.sql).await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(ROOT).unwrap();
    let s = thread.local_read_state().await.unwrap();
    assert_eq!(
        (s.read_inbox_max_id, s.read_outbox_max_id),
        (Some(0), Some(REPLY))
    );
    assert_eq!(s.read_outbox_accept_seq, Some(5));
    assert_eq!(
        (
            s.unread_count,
            s.unread_mention_count,
            s.unread_reaction_count
        ),
        (None, Some(0), None)
    );
    assert_eq!(
        thread
            .local_unread_mentions(None, 1)
            .await
            .unwrap()
            .total_count,
        Some(0)
    );
    assert_eq!(
        chat.local_unread_mentions(None, 1)
            .await
            .unwrap()
            .total_count,
        None
    );
    f.checkpoint(b"cut").await;
    f.close().await;
}
