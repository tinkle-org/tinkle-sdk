use super::*;
use tinkle_sdk_storage::{
    cloud::Pass,
    updates::{Applied, RecentReaction, RecentReactions, Transition},
};

async fn held<T>(
    read: impl std::future::Future<Output = Result<T, TinkleError>>,
    write: impl FnOnce(),
) -> Result<T, TinkleError> {
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let read = HOLD.scope(gates.clone(), read);
    let change = async {
        gates.0.notified().await;
        write();
        gates.1.notify_one();
    };
    let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn draft_tokens_pin_and_nullable_counts_fence_held_heads_independently() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    let c = client(Arc::new(open())).await;
    let mut row = dialog("room", 0);
    let mut d = p::Dialog::decode(row.proto.as_slice()).unwrap();
    d.draft = None;
    d.draft_dialog_id = Some(9);
    d.draft_revision = Some(0);
    row.proto = d.encode_to_vec();
    writer.upsert_dialog(OWNER, &row).unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let mut revision = next(&observer).await.unwrap().revision;
    let changes: &[fn(&mut p::Dialog)] = &[
        |d| d.draft_revision = Some(1),
        |d| d.draft_dialog_id = Some(10),
        |d| {
            d.draft = Some(p::DraftMessage {
                message: "private draft".into(),
                ..Default::default()
            });
        },
        |d| d.pinned = true,
        |d| d.unread_mention_count = None,
        |d| d.unread_reaction_count = Some(0),
        |d| d.unread_reaction_count = Some(i64::MAX),
    ];
    for change in changes {
        change(&mut d);
        row.pinned = d.pinned;
        row.proto = d.encode_to_vec();
        let old = held(c.local_chats(1), || {
            writer.upsert_dialog(OWNER, &row).unwrap()
        })
        .await;
        assert!(matches!(old, Err(TinkleError::Sync(_))));
        let list = c.local_chats(1).await.unwrap();
        assert!(list.revision > revision);
        revision = list.revision;
        assert_eq!(next(&observer).await.unwrap().revision, revision);
        let item = &list.chats[0];
        assert_eq!(item.pinned, d.pinned);
        assert_eq!(item.unread_mention_count, d.unread_mention_count);
        assert_eq!(item.unread_reaction_count, d.unread_reaction_count);
        assert!(item.preview.is_none());
        assert!(writer.own_dialog_proto(OWNER, "room", 7).unwrap().unwrap() == row.proto);
    }
    let unchanged = held(c.local_chats(1), || {
        writer.upsert_dialog(OWNER, &row).unwrap();
        writer.upsert_dialog("user:43", &dialog("room", 1)).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(unchanged.revision, revision);
}

#[tokio::test]
async fn personal_and_shared_pins_reactions_and_poll_results_are_not_edits() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let mut m = message(1);
    m.body_revision = Some(1);
    m.media = Some(p::Media {
        media: Some(p::media::Media::Poll(p::Poll {
            id: 8,
            question: "Which?".into(),
            answers: vec![p::PollAnswer {
                text: "private option".into(),
                option: vec![0xff].into(),
            }],
            ..Default::default()
        })),
    });
    put(&db, std::slice::from_ref(&m));
    let original = m.clone();
    let other =
        project_messages_to_ops(ROOM, std::slice::from_ref(&m), &Default::default()).unwrap();
    db.apply_journal_page_fenced("user:43", ROOM, &other, 50, 0)
        .unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let mut revision = next(&observer).await.unwrap().revision;
    let history = || c.chat_history_snapshot(42, ROOM.into(), 1);
    for body_revision in 2..=6 {
        m.body_revision = Some(body_revision);
        match body_revision {
            2 => m.personal_pin = Some(true),
            3 => m.pinned = true,
            4 => m.personal_pin = Some(false),
            5 => {
                m.reactions = Some(p::MessageReactions {
                    message_id: m.message_id,
                    results: vec![p::ReactionCount {
                        reaction: Some(p::Reaction {
                            emoticon: "⭐".into(),
                            ..Default::default()
                        }),
                        count: 1,
                        chosen: true,
                    }],
                    ..Default::default()
                });
            }
            _ => {
                let Some(p::media::Media::Poll(poll)) = &mut m.media.as_mut().unwrap().media else {
                    unreachable!()
                };
                poll.results = Some(p::PollResults {
                    total_voters: 1,
                    results: vec![p::PollAnswerResult {
                        option: poll.answers[0].option.clone(),
                        voters: 1,
                        chosen: true,
                        correct: None,
                    }],
                });
            }
        }
        let old = held(history(), || put(&db, std::slice::from_ref(&m))).await;
        assert!(matches!(old, Err(TinkleError::Sync(_))));
        let list = c.local_chats(1).await.unwrap();
        let page = history().await.unwrap();
        assert!(page.revision > revision);
        revision = page.revision;
        assert_eq!(next(&observer).await.unwrap().revision, revision);
        assert_eq!(list.revision, revision);
        for body in [&page.messages[0], list.chats[0].preview.as_ref().unwrap()] {
            assert_eq!(body.body_revision, Some(body_revision));
            assert_eq!(body.accept_seq, 1);
            assert!(!body.edited);
            assert_eq!(body.pinned, m.pinned);
            assert_eq!(body.kind, ChatMessageKind::Poll);
            assert_eq!(body.text, "Which?");
        }
        assert!(db.get_messages(OWNER, ROOM, 1, None).unwrap()[0].proto == m.encode_to_vec());
        let other_rows = db.get_messages("user:43", ROOM, 1, None).unwrap();
        assert!(other_rows[0].proto == original.encode_to_vec());
    }
    put(&db, &[original]);
    assert_eq!(history().await.unwrap().revision, revision);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(50));
}

#[tokio::test]
async fn recent_reaction_replacements_only_invalidate_after_commit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let source = support::trust().outbox_namespace();
    let position = || pass.position(&db, &source).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let mut revision = next(&observer).await.unwrap().revision;
    let choice = RecentReaction::Plain {
        emoticon: "⭐".into(),
    };
    for (token, items) in [(b"updated".as_slice(), vec![choice]), (b"cleared", vec![])] {
        let applied = Applied {
            recent_reactions: Some(RecentReactions::new(items).unwrap()),
            ..Default::default()
        };
        let page = || Transition::Page {
            next: token,
            partial: false,
            applied: &applied,
        };
        assert!(position().commit(&db, page(), || false).is_err());
        assert_eq!(c.local_chats(1).await.unwrap().revision, revision);
        position().commit(&db, page(), || true).unwrap();
        let list = c.local_chats(1).await.unwrap();
        assert!(list.chats.is_empty() && list.outbox.is_empty());
        assert!(list.revision > revision);
        revision = list.revision;
        assert_eq!(next(&observer).await.unwrap().revision, revision);
    }
}

#[tokio::test]
async fn independent_name_and_outbox_commits_cannot_mix_in_one_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    let c = client(Arc::new(open())).await;
    put(&writer, &[message(1)]);
    writer.upsert_dialog(OWNER, &dialog("user", 0)).unwrap();
    writer.upsert_user(OWNER, &sender("before")).unwrap();
    writer.upsert_chat(OWNER, &room("old title")).unwrap();
    writer.upsert_user("user:43", &sender("other")).unwrap();
    let job = media_job();
    for id in ["a", "b", "c"] {
        writer
            .insert_outgoing(
                OWNER,
                &OutgoingJob {
                    job_id: id.into(),
                    target_key: DM.into(),
                    ..job.clone()
                },
            )
            .unwrap();
    }
    writer.insert_outgoing(OWNER, &job).unwrap();
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let before = next(&observer).await.unwrap().revision;
    let history = || c.chat_history_snapshot(42, ROOM.into(), 1);
    let old = held(history(), || {
        writer.upsert_user(OWNER, &sender("after")).unwrap();
    })
    .await;
    assert!(matches!(old, Err(TinkleError::Sync(_))));
    let renamed = next(&observer).await.unwrap().revision;
    assert!(renamed > before);
    let old = held(c.local_chats(2), || {
        writer.upsert_chat(OWNER, &room("new title")).unwrap();
    })
    .await;
    assert!(matches!(old, Err(TinkleError::Sync(_))));
    let list = c.local_chats(2).await.unwrap();
    assert!(list.revision > renamed);
    assert_eq!(next(&observer).await.unwrap().revision, list.revision);
    assert_eq!(list.chats[0].title, "after");
    assert_eq!(list.chats[1].title, "new title");
    assert_eq!(list.chats[1].preview.as_ref().unwrap().sender_name, "after");
    assert!(list
        .outbox
        .iter()
        .map(|j| j.operation_id.as_str())
        .eq(["a", "b"]));

    // Force a commit between the two parts of selection, not just before publication.
    let mixed = c
        .chat_snapshot(42, rpc::GET_HISTORY, move |cache, _| {
            let messages = cache.history(ROOM, canonical(ROOM).unwrap(), 1)?;
            assert!(writer.transition_outgoing(OWNER, &job, OutgoingState::Dispatching, &[])?);
            Ok((messages, cache.outbox(Some(ROOM), 1)?))
        })
        .await;
    assert!(matches!(mixed, Err(TinkleError::Sync(_))));
    let page = history().await.unwrap();
    assert!(page.revision > list.revision);
    assert_eq!(next(&observer).await.unwrap().revision, page.revision);
    assert_eq!(page.messages[0].sender_name, "after");
    assert_eq!(page.outbox.len(), 1);
    assert_eq!(page.outbox[0].operation_id, "z");
    assert_eq!(page.outbox[0].state, OutgoingState::Dispatching);
    assert_eq!(page.outbox[0].revision, 1);
    assert!(!c.is_connected().await);
    assert!(c.tracked_targets().await.is_empty());
}

#[tokio::test]
async fn outbox_snapshot_rejects_negative_revisions_and_oversized_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let c = client(db.clone()).await;
    let mut job = media_job();
    db.insert_outgoing(OWNER, &job).unwrap();
    job.job_id = "a".into();
    db.insert_outgoing(OWNER, &job).unwrap();
    let writer = rusqlite::Connection::open(path).unwrap();
    for sql in [
        "UPDATE outgoing_jobs SET revision=-1 WHERE job_id='z'",
        "UPDATE outgoing_jobs SET revision=0,job_id='z'||hex(zeroblob(128)) WHERE job_id='z'",
    ] {
        assert_eq!(writer.execute(sql, []).unwrap(), 1);
        let list = c.local_chats(1).await.unwrap();
        assert_eq!(list.outbox.len(), 1);
        assert_eq!(list.outbox[0].operation_id, "a");
        assert!(matches!(
            c.local_chats(2).await,
            Err(TinkleError::CursorStore(_))
        ));
    }
}
