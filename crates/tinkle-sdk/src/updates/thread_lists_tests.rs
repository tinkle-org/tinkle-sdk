use super::*;
use tinkle_sdk_schema::methods::messagesservice::{GET_UNREAD_MENTIONS, GET_UNREAD_REACTIONS};

fn pins(ids: &[i64]) -> Change {
    Change::MessagePinsChanged(p::MessagePinsChanged {
        target: target(DM),
        thread_root_id: Some(ROOT),
        message_ids: ids.to_vec(),
    })
}

fn mentions() -> Change {
    Change::UnreadMentionsChanged(p::UnreadMentionsChanged {
        target: target(DM),
        thread_root_id: Some(ROOT),
    })
}

fn reactions() -> Change {
    Change::UnreadReactionsChanged(p::UnreadReactionsChanged {
        target: target(DM),
        thread_root_id: Some(ROOT),
    })
}

async fn unread(
    calls: &mut Calls,
    method: &str,
    offset_id: i64,
    count: i32,
    messages: Vec<p::Message>,
) {
    unread_page(calls, method, Some(ROOT), offset_id, count, messages).await;
}

pub(super) async fn unread_page(
    calls: &mut Calls,
    method: &str,
    thread_root_id: Option<i64>,
    offset_id: i64,
    count: i32,
    messages: Vec<p::Message>,
) {
    let (r, tx) = calls.recv().await.unwrap();
    assert_eq!(r.method, method);
    let target = target(DM);
    let bytes = match method {
        GET_UNREAD_MENTIONS => {
            assert_eq!(
                p::GetUnreadMentionsRequest::decode(&*r.payload).unwrap(),
                p::GetUnreadMentionsRequest {
                    target,
                    thread_root_id,
                    offset_id,
                    limit: 32,
                    ..Default::default()
                }
            );
            p::GetUnreadMentionsResponse {
                messages,
                count,
                ..Default::default()
            }
            .encode_to_vec()
        }
        GET_UNREAD_REACTIONS => {
            assert_eq!(
                p::GetUnreadReactionsRequest::decode(&*r.payload).unwrap(),
                p::GetUnreadReactionsRequest {
                    target,
                    thread_root_id,
                    offset_id,
                    limit: 32,
                    ..Default::default()
                }
            );
            p::GetUnreadReactionsResponse {
                messages,
                count,
                ..Default::default()
            }
            .encode_to_vec()
        }
        _ => unreachable!(),
    };
    tx.send(bytes).unwrap();
}

impl Fixture {
    fn stored(&self, id: i64) -> p::Message {
        let bytes: Vec<u8> = self.sql.query_row(
            "SELECT proto FROM messages WHERE principal=? AND conversation_key=? AND message_id=?",
            (USER, DM, id),
            |r| r.get(0),
        ).unwrap();
        p::Message::decode(&*bytes).unwrap()
    }

    fn assert_list(&self, kind: &str, expected: Option<&[i64]>) {
        use rusqlite::OptionalExtension;
        let scope = (USER, DM, ROOT, kind);
        let count = self.sql.query_row(
            "SELECT total FROM recipient_thread_unread_v1 JOIN recipient_updates_v1 USING(principal,deployment)
             WHERE principal=? AND target=? AND root=? AND kind=?",
            scope, |r| r.get::<_, usize>(0),
        ).optional().unwrap();
        assert_eq!(count, expected.map(<[i64]>::len));
        let mut stmt = self.sql.prepare(
            "SELECT message_id FROM recipient_thread_unread_items_v1 u JOIN messages m USING(principal,message_id)
             WHERE u.principal=? AND target=? AND root=? AND kind=? AND m.conversation_key=u.target
             ORDER BY accept_seq DESC",
        ).unwrap();
        let ids = stmt
            .query_map(scope, |r| r.get::<_, i64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(ids, expected.unwrap_or_default());
    }
}

#[tokio::test]
async fn denied_exact_thread_pin_resumes_without_publishing_discovery() {
    use super::super::own_dialog_tests as gateway;

    let f = Fixture::new().await;
    let old = body(DM, REPLY, 1);
    f.seed(std::slice::from_ref(&old));
    let pass = f.pass.clone();
    let dir = f.close().await;
    let path = dir.path().join("threads.sqlite");
    let mut current = body(DM, REPLY, 3);
    current.personal_pin = Some(true);
    for denied in [true, false] {
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, mut server) = gateway::connected(db.clone()).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        let pass = Pass {
            id: if denied { 42 } else { 43 },
            ..pass.clone()
        };
        pass.begin(&db).unwrap();
        let stored = || {
            let snap = db.capture_search_snapshot(USER).unwrap();
            let bytes = db.search_reference(&snap, DM, REPLY).unwrap().unwrap();
            p::Message::decode(&*bytes).unwrap()
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(
                    b"cut",
                    b"next",
                    vec![p::Update {
                        change: Some(pins(&[REPLY])),
                    }],
                )
                .await;
            if denied {
                for offset_id in [None, Some(REPLY)] {
                    let mut page = listed(DM);
                    if offset_id.is_some() {
                        page.messages.clear();
                    }
                    server
                        .request(
                            LIST_THREAD_MESSAGES,
                            p::ListThreadMessagesRequest {
                                target: target(DM),
                                message_id: ROOT,
                                offset_id,
                                limit: 32,
                                ..Default::default()
                            },
                        )
                        .await
                        .send(Outcome::Payload(page.encode_to_vec()))
                        .unwrap();
                }
            }
            let held = server
                .request(
                    GET_MESSAGES,
                    p::GetMessagesRequest {
                        target: target(DM),
                        message_ids: vec![ROOT, REPLY],
                    },
                )
                .await;
            assert_eq!(stored(), old);
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
            if denied {
                gateway::deny(held);
            } else {
                held.send(Outcome::Payload(
                    p::GetMessagesResponse {
                        messages: vec![body(DM, ROOT, 1), current.clone()],
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            }
        });
        if denied {
            assert!(step.is_err() && client.session_state.denied());
            assert_eq!(stored(), old);
        } else {
            assert!(matches!(step, Ok(Step::Done)));
            assert_eq!(stored(), current);
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"next".as_slice())
            );
        }
        assert_eq!(db.load_journal(USER, DM).unwrap(), Some(71));
        server.close(client).await;
    }
}

#[tokio::test]
async fn thread_pins_use_exact_personal_and_shared_fields_even_for_empty_selectors() {
    let mut f = Fixture::new().await;
    let mut other = body(DM, 4, 1);
    other.reply_to.as_mut().unwrap().thread_root_id = 700;
    other.personal_pin = Some(true);
    other.pinned = true;
    let mut old = body(DM, 2, 1);
    old.pinned = true;
    old.personal_pin = Some(true);
    f.seed(&[old, other.clone()]);
    let mut private = body(DM, 2, 2);
    private.personal_pin = Some(true);
    let mut shared = body(DM, REPLY, 3);
    shared.pinned = true;
    shared.personal_pin = Some(false);
    let result = f
        .step(vec![pins(&[])], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, 2, REPLY],
                vec![body(DM, ROOT, 1), shared.clone(), private.clone()],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    assert_eq!(f.stored(2), private);
    assert_eq!(f.stored(REPLY), shared);
    assert_eq!(f.stored(4), other);
    let changes = vec![pins(&[3, REPLY]), pins(&[3]), changed(DM)];
    let mut current = listed(DM);
    current.messages = vec![shared.clone()];
    let result = f
        .step_from(b"next", b"end", changes, async |calls| {
            list(calls, DM, current).await;
            bodies(
                calls,
                DM,
                &[ROOT, 2, REPLY, 3],
                vec![body(DM, ROOT, 1), private, shared, body(DM, 3, 2)],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"end").await;
    let f = Fixture::open(f.close().await, 42).await;
    assert_eq!(f.stored(3).personal_pin, None);
    assert_eq!(f.stored(2).personal_pin, Some(true));
    assert_eq!(f.stored(REPLY).personal_pin, Some(false));
    assert!(f.stored(REPLY).pinned);
    assert!(f.db.cached_message_ids("user:43", DM).unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn thread_mentions_coalesce_with_markers_and_commit_only_with_exact_members() {
    let mut f = Fixture::new().await;
    f.seed(&[body(DM, ROOT, 1)]);
    let changes = vec![
        mentions(),
        read(DM, p::ReadScope::Inbox),
        mentions(),
        pins(&[3]),
    ];
    let repair = async |calls: &mut Calls| {
        list(calls, DM, listed(DM)).await;
        unread(calls, GET_UNREAD_MENTIONS, 0, 2, vec![body(DM, 6, 2)]).await;
        unread(calls, GET_UNREAD_MENTIONS, 6, 2, vec![body(DM, REPLY, 2)]).await;
        unread(calls, GET_UNREAD_MENTIONS, REPLY, 2, vec![]).await;
        bodies(
            calls,
            DM,
            &[ROOT, 3, REPLY, 6],
            vec![
                body(DM, ROOT, 2),
                body(DM, 3, 2),
                body(DM, REPLY, 2),
                body(DM, 6, 2),
            ],
        )
        .await;
    };
    f.sql
        .execute_batch(
            "CREATE TRIGGER fail_cut BEFORE UPDATE OF checkpoint ON recipient_updates_v1
             BEGIN SELECT RAISE(ABORT,'checkpoint'); END;",
        )
        .unwrap();
    assert!(f.step(changes.clone(), repair).await.is_err());
    f.checkpoint(b"cut").await;
    f.assert_list("mentions", None);
    assert_eq!(f.stored(ROOT).body_revision, Some(1));
    f.sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    assert!(matches!(f.step(changes, repair).await, Ok(Step::Done)));
    let f = Fixture::open(f.close().await, 43).await;
    f.checkpoint(b"next").await;
    f.assert_list("mentions", Some(&[6, REPLY]));
    f.assert_list("reactions", None);
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM dialogs", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        0
    );
    f.close().await;
}

async fn both(calls: &mut Calls) {
    list(calls, DM, listed(DM)).await;
    for method in [GET_UNREAD_MENTIONS, GET_UNREAD_REACTIONS] {
        unread(calls, method, 0, 1, vec![body(DM, 3, 2)]).await;
        unread(calls, method, 3, 1, vec![]).await;
    }
    bodies(
        calls,
        DM,
        &[ROOT, REPLY, 3],
        vec![body(DM, ROOT, 1), body(DM, REPLY, 2), body(DM, 3, 2)],
    )
    .await;
}

#[tokio::test]
async fn thread_reactions_replace_independently_and_only_changed_membership_advances_revision() {
    let mut f = Fixture::new().await;
    assert!(matches!(
        f.step(vec![reactions(), mentions(), reactions()], both)
            .await,
        Ok(Step::Done)
    ));
    f.assert_list("mentions", Some(&[3]));
    f.assert_list("reactions", Some(&[3]));
    let chat = f.client.chat(crate::ChatId::User(7)).unwrap();
    let before = chat.local_messages(1).await.unwrap().revision;
    let empty = async |calls: &mut Calls| {
        list(calls, DM, listed(DM)).await;
        unread(calls, GET_UNREAD_REACTIONS, 0, 0, vec![]).await;
        bodies(
            calls,
            DM,
            &[ROOT, 3, REPLY],
            vec![body(DM, ROOT, 1), body(DM, 3, 2), body(DM, REPLY, 2)],
        )
        .await;
    };
    assert!(matches!(
        f.step_from(b"next", b"zero", vec![reactions()], empty)
            .await,
        Ok(Step::Done)
    ));
    let after = chat.local_messages(1).await.unwrap().revision;
    assert!(after > before);
    f.assert_list("reactions", Some(&[]));
    f.assert_list("mentions", Some(&[3]));
    assert!(matches!(
        f.step_from(b"zero", b"end", vec![reactions()], empty).await,
        Ok(Step::Done)
    ));
    assert_eq!(chat.local_messages(1).await.unwrap().revision, after);
    f.checkpoint(b"end").await;
    f.close().await;
}

#[tokio::test]
async fn thread_lists_withdraw_on_missing_root_member_loss_and_wipe() {
    for cause in ["root", "reparent", "withhold", "wipe", "access"] {
        let mut f = Fixture::new().await;
        assert!(matches!(
            f.step(vec![mentions(), reactions()], both).await,
            Ok(Step::Done)
        ));
        match cause {
            "root" => {
                let result = f
                    .step_from(b"next", b"end", vec![mentions()], async |calls| {
                        list(calls, DM, listed(DM)).await;
                        unread(calls, GET_UNREAD_MENTIONS, 0, 0, vec![]).await;
                        bodies(calls, DM, &[ROOT, 3, REPLY], vec![]).await;
                    })
                    .await;
                assert!(result.is_err());
                f.checkpoint(b"next").await;
            }
            "reparent" => {
                let mut moved = body(DM, 3, 3);
                moved.reply_to.as_mut().unwrap().thread_root_id = 777;
                f.seed(&[moved]);
            }
            "withhold" => {
                let mut ops = tinkle_sdk_storage::CacheOps::default();
                ops.body_invalidations.push((DM.into(), 3, 3));
                let scope = f.db.capture_message_scope(USER, DM).unwrap();
                f.db.apply_journal_page_with_scope(USER, DM, &ops, 72, &scope)
                    .unwrap();
            }
            "wipe" => f.db.clear_principal(USER).unwrap(),
            _ => {
                f.reader
                    .position(&f.pass)
                    .await
                    .unwrap()
                    .quarantine(&f.db, &[DM.into()], || true)
                    .unwrap();
            }
        }
        for table in [
            "recipient_thread_unread_v1",
            "recipient_thread_unread_items_v1",
        ] {
            assert_eq!(
                f.sql
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, usize>(0))
                    .unwrap(),
                0,
                "{cause}"
            );
        }
        f.close().await;
    }
}

#[tokio::test]
async fn unscoped_pins_commit_exact_bodies_and_empty_selector_repair_with_checkpoint() {
    let mut f = Fixture::new().await;
    let hint = |ids: &[i64]| {
        Change::MessagePinsChanged(p::MessagePinsChanged {
            target: target(DM),
            thread_root_id: None,
            message_ids: ids.to_vec(),
        })
    };
    let mut old = body(DM, ROOT, 1);
    old.pinned = true;
    old.personal_pin = Some(true);
    f.seed(&[old.clone()]);
    for ids in [vec![0], vec![2, 2], (1..=101).collect()] {
        assert!(f.step(vec![hint(&ids)], async |_| {}).await.is_err());
    }
    assert!(f
        .step(vec![hint(&[ROOT])], async |calls| {
            bodies(calls, DM, &[ROOT], vec![body(ROOM, ROOT, 2)]).await;
        })
        .await
        .is_err());
    f.checkpoint(b"cut").await;
    assert_eq!(f.stored(ROOT), old);
    assert!(f
        .reader
        .position(&f.pass)
        .await
        .unwrap()
        .targets(&f.db)
        .unwrap()
        .is_empty());

    assert!(matches!(
        f.step(vec![hint(&[]), hint(&[])], async |_| {}).await,
        Ok(Step::Rescan)
    ));
    f.checkpoint(b"next").await;
    assert_eq!(
        f.reader
            .position(&f.pass)
            .await
            .unwrap()
            .targets(&f.db)
            .unwrap(),
        [DM]
    );
    assert_eq!(f.stored(ROOT), old);
    f.close().await;

    let mut f = Fixture::new().await;
    f.seed(&[old]);
    let mut fresh = body(DM, ROOT, 2);
    fresh.personal_pin = Some(true);
    assert!(matches!(
        f.step(vec![hint(&[ROOT]), hint(&[ROOT])], async |calls| {
            bodies(calls, DM, &[ROOT], vec![fresh.clone()]).await;
        })
        .await,
        Ok(Step::Rescan)
    ));
    f.checkpoint(b"next").await;
    assert_eq!(f.stored(ROOT), fresh);
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    f.close().await;
}

#[tokio::test]
async fn thread_lists_reject_invalid_selectors_and_foreign_or_stale_bodies() {
    let mut f = Fixture::new().await;
    let Change::MessagePinsChanged(mut unscoped) = pins(&[]) else {
        unreachable!()
    };
    unscoped.thread_root_id = Some(0);
    for invalid in [
        Change::MessagePinsChanged(unscoped),
        pins(&[0]),
        pins(&[2, 2]),
        pins(&(1..=101).collect::<Vec<_>>()),
    ] {
        assert!(f.step(vec![invalid], async |_| {}).await.is_err());
    }
    let mut foreign = body(DM, 2, 2);
    foreign.from_id = 8;
    let mut wrong = body(DM, 2, 2);
    wrong.reply_to.as_mut().unwrap().thread_root_id = 777;
    for bad in [
        foreign,
        wrong.clone(),
        body(ROOM, 2, 2),
        body(DM, ROOT, 2),
        body(DM, REPLY, 1),
    ] {
        let result = f
            .step(vec![reactions()], async |calls| {
                list(calls, DM, listed(DM)).await;
                unread(calls, GET_UNREAD_REACTIONS, 0, 1, vec![bad]).await;
            })
            .await;
        assert!(result.is_err());
    }
    for bad in [vec![], vec![wrong], vec![body(DM, 2, 3)]] {
        let result = f
            .step(vec![mentions(), pins(&[2])], async |calls| {
                list(calls, DM, listed(DM)).await;
                unread(calls, GET_UNREAD_MENTIONS, 0, 1, vec![body(DM, 2, 2)]).await;
                unread(calls, GET_UNREAD_MENTIONS, 2, 1, vec![]).await;
                let mut rows = vec![body(DM, ROOT, 1), body(DM, REPLY, 2)];
                rows.extend(bad);
                bodies(calls, DM, &[ROOT, 2, REPLY], rows).await;
            })
            .await;
        assert!(result.is_err());
    }
    f.checkpoint(b"cut").await;
    f.assert_list("mentions", None);
    f.assert_list("reactions", None);
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn thread_unread_rejects_cycles_count_drift_and_incomplete_lists() {
    let mut f = Fixture::new().await;
    for (count, rows) in [(2, vec![body(DM, 3, 2)]), (1, vec![]), (2, vec![])] {
        let result = f
            .step(vec![mentions()], async |calls| {
                list(calls, DM, listed(DM)).await;
                unread(calls, GET_UNREAD_MENTIONS, 0, 2, vec![body(DM, 3, 2)]).await;
                unread(calls, GET_UNREAD_MENTIONS, 3, count, rows).await;
            })
            .await;
        assert!(result.is_err());
        f.checkpoint(b"cut").await;
        f.assert_list("mentions", None);
    }
    f.close().await;
}

#[tokio::test]
async fn thread_unread_resumes_at_the_durable_edge_without_publishing_a_prefix() {
    let mut f = Fixture::new().await;
    let changes = vec![mentions(), reactions(), pins(&[]), mentions()];
    let ids: Vec<_> = (10..40).rev().collect();
    let result = f
        .step(changes.clone(), async |calls| {
            let mut page = listed(DM);
            page.count = 31;
            list(calls, DM, page).await;
            let mut edge = 0;
            for &id in &ids {
                unread(calls, GET_UNREAD_MENTIONS, edge, 30, vec![body(DM, id, 2)]).await;
                edge = id;
            }
        })
        .await;
    assert!(matches!(result, Ok(Step::More)));
    let mut f = Fixture::open(f.close().await, 44).await;
    f.checkpoint(b"cut").await;
    f.assert_list("mentions", None);
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    let result = f
        .step(changes, async |calls| {
            unread(calls, GET_UNREAD_MENTIONS, 10, 30, vec![]).await;
            unread(calls, GET_UNREAD_REACTIONS, 0, 0, vec![]).await;
            let batch: Vec<_> = [ROOT, REPLY]
                .into_iter()
                .chain(ids.iter().copied())
                .collect();
            let rows = batch.iter().map(|&id| body(DM, id, 2)).collect();
            bodies(calls, DM, &batch, rows).await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    f.assert_list("mentions", Some(&ids));
    f.assert_list("reactions", Some(&[]));
    f.close().await;
}
