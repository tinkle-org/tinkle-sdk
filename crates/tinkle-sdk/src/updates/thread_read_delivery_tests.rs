//! Recipient hints select a reader. Only its current, committed result is observable.
use super::super::super::{benefits_tests, Mode as SyncMode};
use super::*;

fn hints(root: Option<i64>, reverse: bool) -> Vec<Change> {
    let mut changes = Vec::new();
    for scope in [p::ReadScope::Inbox, p::ReadScope::Outbox] {
        let mut markers = [(8, Some(91)), (8, Some(91)), (REPLY, None)];
        if reverse {
            markers.reverse();
        }
        for (max_message_id, unread_count) in markers {
            changes.push(Change::ReadStateChanged(p::ReadStateChanged {
                target: target(DM),
                scope: scope as i32,
                max_message_id,
                unread_count,
                thread_root_id: root,
            }));
        }
    }
    for _ in 0..2 {
        changes.extend([mention(root).change.unwrap(), reactions(root)]);
    }
    changes
}

async fn thread_pages(calls: &mut Calls, id: i64) {
    let mut page = listed(DM);
    page.messages = vec![body(DM, id, 2)];
    page.read_outbox_max_id = Some(id);
    list(calls, DM, page).await;
    for method in [rpc::GET_UNREAD_MENTIONS, rpc::GET_UNREAD_REACTIONS] {
        lists::unread_page(calls, method, Some(ROOT), 0, 1, vec![body(DM, id, 2)]).await;
        lists::unread_page(calls, method, Some(ROOT), id, 1, vec![]).await;
    }
}

pub(super) async fn publish(
    f: &mut Fixture,
    root: Option<i64>,
    after: &[u8],
    next: &'static [u8],
    id: i64,
    reverse: bool,
) {
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap().revision;
    let step = f
        .step_from(after, next, hints(root, reverse), async |calls| {
            if root.is_some() {
                thread_pages(calls, id).await;
                bodies(
                    calls,
                    DM,
                    &[ROOT, id],
                    vec![body(DM, ROOT, 1), body(DM, id, 2)],
                )
                .await;
            }
        })
        .await;
    if root.is_some() {
        assert!(matches!(step, Ok(Step::Done)));
    } else {
        assert!(matches!(step, Ok(Step::Rescan)));
        let g = f.client.session_generation().unwrap();
        let dialog = |count| {
            p::GetDialogsResponse {
                dialogs: vec![p::Dialog {
                    target: target(DM),
                    top_message: id,
                    read_inbox_max_id: id,
                    read_outbox_max_id: Some(0),
                    unread_count: count,
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec()
        };
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let (late, ()) = tokio::join!(
            f.reader.repair_dialogs(&g, 42, g.dialogs.revision()),
            async {
                let (_, held) = receive(&mut f.calls, rpc::GET_DIALOGS).await;
                g.dialogs.hint(&[]);
                held.send(dialog(99)).unwrap();
            }
        );
        assert!(late.is_err());
        assert_eq!(chat.local_read_state().await.unwrap().unread_count, None);
        let (scan, ()) = tokio::join!(
            f.reader.repair_dialogs(&g, 42, g.dialogs.revision()),
            async {
                let (_, tx) = receive(&mut f.calls, rpc::GET_DIALOGS).await;
                tx.send(dialog(2)).unwrap();
            }
        );
        scan.unwrap();
        let state = chat.local_read_state().await.unwrap();
        assert_eq!(
            (state.unread_mention_count, state.unread_reaction_count),
            (None, None)
        );
        populate_chat_lists(f, id).await;
    }
    f.checkpoint(next).await;
    let revision = check(&f.client, root, Some(id)).await;
    assert!(revision > before);
    assert_eq!(
        timeout(PAGE_TIME, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision,
        revision
    );
    observer.stop();
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), None);
}

#[tokio::test]
async fn reversed_same_direction_reads_use_the_same_authoritative_markers() {
    for root in [None, Some(ROOT)] {
        let mut f = Fixture::new().await;
        publish(&mut f, root, b"cut", b"next", REPLY, true).await;
        let f = Fixture::open(f.close().await, 42).await;
        f.checkpoint(b"next").await;
        check(&f.client, root, Some(REPLY)).await;
        f.close().await;
    }
}

pub(super) async fn check(client: &Client, root: Option<i64>, expected: Option<i64>) -> i64 {
    let chat = client.chat(ChatId::User(7)).unwrap();
    let (state, mentions, reactions) = if let Some(root) = root {
        let thread = chat.thread(root).unwrap();
        (
            thread.local_read_state().await.unwrap(),
            thread.local_unread_mentions(None, 2).await.unwrap(),
            thread.local_unread_reactions(None, 2).await.unwrap(),
        )
    } else {
        (
            chat.local_read_state().await.unwrap(),
            chat.local_unread_mentions(None, 2).await.unwrap(),
            chat.local_unread_reactions(None, 2).await.unwrap(),
        )
    };
    let zero = expected.map(|_| 0);
    let markers = if root.is_some() {
        (zero, expected)
    } else {
        (expected, zero)
    };
    assert_eq!((state.read_inbox_max_id, state.read_outbox_max_id), markers);
    let sequence = |id| if id == REPLY { 5 } else { id };
    assert_eq!(
        (state.read_inbox_accept_seq, state.read_outbox_accept_seq),
        (markers.0.map(sequence), markers.1.map(sequence))
    );
    assert_eq!(
        state.unread_count,
        expected.filter(|_| root.is_none()).map(|_| 2)
    );
    let total = expected.map(|_| 1);
    assert_eq!(
        (state.unread_mention_count, state.unread_reaction_count),
        (total, total)
    );
    for page in [mentions, reactions] {
        assert_eq!(page.revision, state.revision);
        assert_eq!(page.total_count, total);
        assert_eq!(
            page.coverage,
            if expected.is_some() {
                LocalCoverage::Complete
            } else {
                LocalCoverage::Unknown
            }
        );
        assert!(page.messages.iter().map(|m| m.message_id).eq(expected));
    }
    state.revision
}

#[tokio::test]
async fn recipient_duplicate_reads_and_populated_lists_rebuild_only_from_fresh_evidence() {
    for root in [None, Some(ROOT)] {
        let mut f = Fixture::new().await;
        publish(&mut f, root, b"cut", b"next", REPLY, false).await;
        let pass = f.pass.clone();
        let dir = f.close().await;
        let path = dir.path().join("threads.sqlite");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, mut server) = connected(open()).await;
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
        let before = check(&client, root, Some(REPLY)).await;
        server.reset(&reader, &pass).await;
        assert!(check(&client, root, None).await > before);
        server.close(client).await;
        drop(reader);

        // Reopen without Fixture::open: its initial cut must not satisfy a pending build.
        let (client, mut server) = connected(open()).await;
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(SyncMode::Incremental).0;
        let mgr = reader.live_mgr().await.unwrap();
        let mut status = mgr.cloud_status.subscribe();
        let serve = async {
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
            benefits_tests::empty_inventory(&mut server).await;
            let poll = server
                .request(
                    LIST_UPDATES,
                    p::ListUpdatesRequest {
                        after_checkpoint: b"reset".as_slice().into(),
                        limit: LIMIT,
                    },
                )
                .await;
            check(&client, root, None).await;
            let response = p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::CaughtUp(p::UpdateState {
                    checkpoint: b"rebuilt".as_slice().into(),
                })),
            };
            poll.send(Outcome::Payload(response.encode_to_vec()))
                .unwrap();
            let done = status
                .wait_for(|s| matches!(s.status, Status::CaughtUp | Status::Failed))
                .await
                .unwrap();
            assert_eq!(done.status, Status::CaughtUp);
        };
        tokio::select! {
            result = reader.cloud_pass(&mgr, USER.into(), (0, 0)) => panic!("early pass exit: {result:?}"),
            result = timeout(PAGE_TIME, serve) => result.unwrap(),
        }
        server.close(client).await;
        drop((reader, mgr, status));
        let mut f = Fixture::open(dir, 43).await;
        f.checkpoint(b"rebuilt").await;
        check(&f.client, root, None).await;
        publish(&mut f, root, b"rebuilt", b"fresh", 8, true).await;
        let f = Fixture::open(f.close().await, 44).await;
        f.checkpoint(b"fresh").await;
        check(&f.client, root, Some(8)).await;
        f.close().await;
    }
}

#[tokio::test]
async fn superseded_thread_pass_cannot_publish_held_exact_read_or_lists() {
    let mut f = Fixture::new().await;
    let db = f.db.clone();
    let replacement = Pass {
        id: 42,
        ..f.pass.clone()
    };
    let step = f
        .step(hints(Some(ROOT), false), async |calls| {
            thread_pages(calls, REPLY).await;
            let (_, held) = receive(calls, GET_MESSAGES).await;
            replacement.begin(&db).unwrap();
            held.send(
                p::GetMessagesResponse {
                    messages: vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        })
        .await;
    assert!(step.is_err());
    drop(db);
    let f = Fixture::open(f.close().await, 43).await;
    f.checkpoint(b"cut").await;
    check(&f.client, Some(ROOT), None).await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn overlapping_live_hint_replaces_held_chat_list_without_publishing_a_prefix() {
    for (method, change) in [
        (rpc::GET_UNREAD_MENTIONS, mention(None).change.unwrap()),
        (rpc::GET_UNREAD_REACTIONS, reactions(None)),
    ] {
        let mut f = Fixture::new().await;
        assert!(matches!(
            f.step(vec![change.clone()], async |_| {}).await,
            Ok(Step::Rescan)
        ));
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let before = chat.local_read_state().await.unwrap().revision;
        let serve = async {
            let member = body(DM, REPLY, 1);
            lists::unread_page(&mut f.calls, method, None, 0, 1, vec![member.clone()]).await;
            lists::unread_page(&mut f.calls, method, None, REPLY, 1, vec![]).await;
            let (_, held) = receive(&mut f.calls, GET_MESSAGES).await;
            let mgr = f.reader.live_mgr().await.unwrap();
            f.reader
                .apply_message_updates(
                    f.reader.message_update_scope().await.unwrap(),
                    &[p::Update {
                        change: Some(change),
                    }],
                    &mgr,
                )
                .await;
            held.send(
                p::GetMessagesResponse {
                    messages: vec![member],
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
            // The supervisor only dispatches this replacement after the old commit attempt.
            let (_, fresh) = receive(&mut f.calls, method).await;
            assert_eq!(check(&f.client, None, None).await, before);
            assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
            fresh.send(vec![]).unwrap();
            drained(&f.sql).await;
        };
        tokio::select! {
            _ = f.client.supervise_chat_lists() => panic!("list supervisor exited"),
            result = timeout(PAGE_TIME, serve) => result.unwrap(),
        }
        let f = Fixture::open(f.close().await, 42).await;
        f.checkpoint(b"next").await;
        let chat = f.client.chat(ChatId::User(7)).unwrap();
        let state = chat.local_read_state().await.unwrap();
        assert!(state.revision > before);
        let counts = if method == rpc::GET_UNREAD_MENTIONS {
            (Some(0), None)
        } else {
            (None, Some(0))
        };
        assert_eq!(
            (state.unread_mention_count, state.unread_reaction_count),
            counts
        );
        assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
        f.close().await;
    }
}
