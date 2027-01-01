use super::*;
use crate::{
    cache_projector::project_messages_to_ops, chats::snapshots::tests::HOLD,
    session_review_tests::support, Enrollment, Storage, TrustSource,
};
use std::{sync::Arc, time::Duration};
use tinkle_sdk_storage::{
    cloud::{Pass, Progress},
    CacheOps,
};
use tokio::sync::Notify;

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const DM: &str = "target:user:7";
const MAX: i64 = i64::MAX;

async fn client(db: Arc<Storage>, addr: std::net::SocketAddr) -> Client {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let source = TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    };
    let c = Client::new_sqlite(support::config(addr), source, db);
    c.set_principal_user_id(42).await;
    c
}

async fn offline(db: Arc<Storage>) -> Client {
    client(db, "127.0.0.1:1".parse().unwrap()).await
}

fn message(id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(canonical(ROOM).unwrap()),
        message_id: id,
        from_id: 7,
        accept_seq: Some(seq),
        body_revision: Some(1),
        message: format!("body {id}"),
        date: Some(prost_types::Timestamp {
            seconds: 5_000_000_000,
            nanos: 0,
        }),
        ..Default::default()
    }
}

fn put(db: &Storage, key: &str, messages: &[p::Message]) {
    let ops = project_messages_to_ops(key, messages, &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, key, &ops, 50, 0)
        .unwrap();
}

fn ids(page: &LocalMessagePage) -> Vec<i64> {
    page.messages.iter().map(|m| m.message_id).collect()
}

#[tokio::test]
async fn dm_sender_is_checked_even_when_cached_metadata_matches() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let target = Some(canonical(DM).unwrap());
    let rows = [7, 8, 42].map(|from_id| p::Message {
        target,
        from_id,
        ..message(from_id, from_id)
    });
    put(&db, DM, &rows);
    let history = c.local_history(42, DM.into(), 3).await.unwrap();
    assert_eq!(
        history.iter().map(|m| m.from_id).collect::<Vec<_>>(),
        [42, 7]
    );
    let api = c.messages();
    let req = p::SearchRequest {
        limit: 3,
        ..Default::default()
    };
    let page = api.search(req.clone()).await.unwrap();
    assert_eq!(page.messages, [rows[2].clone(), rows[0].clone()]);
    for (id, valid) in [(8, false), (42, true)] {
        let result = api
            .search(p::SearchRequest {
                target,
                offset_message_id: Some(id),
                ..req.clone()
            })
            .await;
        assert_eq!(result.is_ok(), valid);
    }
}

#[tokio::test]
async fn both_directions_seek_past_hidden_rows_and_preserve_lookup_slots() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let mut unordered = message(99, 1);
    unordered.accept_seq = None;
    let mut ttl = message(8, 3);
    ttl.ttl_period = 10;
    let mut pending = message(2, 4);
    pending.scheduled_state = p::MessageScheduledState::Pending as i32;
    put(
        &db,
        ROOM,
        &[
            unordered,
            message(MAX, 1),
            message(3, 2),
            ttl,
            pending,
            message(4, 5),
        ],
    );
    let latest = chat.local_message_page(None, 1).await.unwrap();
    assert_eq!(ids(&latest), [4]);
    assert!(latest.newer.is_none());
    assert_eq!(latest.coverage, LocalCoverage::Unknown);
    let dm = c.chat(ChatId::User(7)).unwrap();
    assert!(dm
        .local_message_page(latest.older.clone(), 1)
        .await
        .is_err());
    let hidden = chat.local_message_page(latest.older, 2).await.unwrap();
    assert!(hidden.messages.is_empty());
    assert!(hidden.newer.is_some() && hidden.older.is_some());
    let first = chat.local_message_page(hidden.older, 2).await.unwrap();
    assert_eq!(ids(&first), [MAX, 3]);
    assert!(first.older.is_none());
    let forward = chat.local_message_page(first.newer, 2).await.unwrap();
    assert!(forward.messages.is_empty() && forward.older.is_some());
    let last = chat.local_message_page(forward.newer, 2).await.unwrap();
    assert_eq!(ids(&last), [4]);
    assert!(last.newer.is_none());
    let lookup = chat
        .local_messages_by_id(vec![3, MAX, 8, 99, 1, MAX])
        .await
        .unwrap();
    assert_eq!(lookup.revision, latest.revision);
    assert_eq!(
        lookup
            .messages
            .iter()
            .map(|m| m.as_ref().map(|m| m.message_id))
            .collect::<Vec<_>>(),
        [Some(3), Some(MAX), None, None, None, Some(MAX)]
    );
    for id in [8, 1] {
        assert!(c
            .media_message(42, ChatId::Room(7), id)
            .await
            .unwrap()
            .is_none());
    }
    assert!(dm.local_message(MAX).await.unwrap().messages[0].is_none());
    assert!(chat.local_message(0).await.is_err());
    assert!(chat.local_messages_by_id(vec![1; 101]).await.is_err());
    assert!(chat.local_message_page(None, 201).await.is_err());
    assert!(c.tracked_targets().await.is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(50));
}

#[tokio::test]
async fn withheld_bytes_count_but_lookahead_is_not_a_selected_body() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let mut rows = [message(1, 1), message(2, 2)];
    for row in &mut rows {
        row.message = "x".repeat(1_050_000);
        row.ttl_period = 1;
    }
    put(&db, ROOM, &rows);
    let page = chat.local_message_page(None, 1).await.unwrap();
    assert!(page.messages.is_empty() && page.older.is_some());
    assert!(chat.local_message_page(None, 2).await.is_err());
    assert!(chat.local_messages_by_id(vec![1, 1]).await.is_err());
    assert!(c
        .search_local_messages(Default::default(), None, 2)
        .await
        .is_err());
}

#[tokio::test]
async fn coverage_requires_a_verified_history_prefix_even_at_exhaustion() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
        id: 1,
    };
    pass.begin(&db).unwrap();
    pass.discover(&db, &[ROOM.into()], 0).unwrap();
    let next = || pass.next(&db, 0).unwrap().unwrap();
    pass.advance(&db, &next(), Progress::Complete, None, 0, None)
        .unwrap();
    let commit = |m, progress, anchor| {
        let ops = project_messages_to_ops(ROOM, &[m], &Default::default()).unwrap();
        let fence = db.capture_message_scope(OWNER, ROOM).unwrap();
        let work = next().with_history_report(2, true);
        pass.advance(&db, &work, progress, anchor, 0, Some((&ops, &fence)))
            .unwrap();
    };
    commit(message(3, 2), Progress::More, Some(3));
    let page = chat.local_message_page(None, 1).await.unwrap();
    assert_eq!(page.coverage, LocalCoverage::Partial);
    assert!(page.older.is_none());
    commit(message(MAX, 1), Progress::Complete, None);
    let page = chat.local_message_page(None, 1).await.unwrap();
    assert_eq!(page.coverage, LocalCoverage::Complete);
    assert!(page.older.is_some());
    db.mark_rebuild(OWNER, ROOM).unwrap();
    assert!(chat.local_message_page(page.older, 1).await.is_err());
    let retired = chat.local_message_page(None, 2).await.unwrap();
    assert_eq!(retired.coverage, LocalCoverage::Unknown);
    assert!(retired.messages.is_empty());
}

#[tokio::test]
async fn search_uses_only_disclosed_text_and_validates_thread_roles() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let root = message(MAX, 1);
    let mut rows: Vec<_> = (2..=9).map(|id| message(id, id)).collect();
    for row in &mut rows {
        row.reply_to = Some(p::MessageReplyHeader {
            thread_root_id: MAX,
            reply_to_message_id: MAX,
            ..Default::default()
        });
        row.message = "aBÜ%_*\"雪tail".into();
    }
    rows[1].from_id = 8;
    rows[2].entities.push(p::Entity::default());
    rows[3].media = Some(p::Media::default());
    rows[4].date = None;
    rows[5].date.as_mut().unwrap().nanos = 1;
    rows[6].reply_to.as_mut().unwrap().reply_to_peer_id = 77;
    rows[7].reply_to.as_mut().unwrap().thread_root_id = 2;
    rows.push(root);
    put(&db, ROOM, &rows);
    let mut q = LocalMessageSearch {
        chat: Some(ChatId::Room(7)),
        root_id: Some(MAX),
        text: "bü%_*\"雪".into(),
        sender_id: Some(7),
        kind: Some(ChatMessageKind::Text),
        min_date: Some(5_000_000_000),
        max_date: Some(5_000_000_000),
    };
    let search = |q| c.search_local_messages(q, None, 20);
    assert_eq!(ids(&search(q.clone()).await.unwrap()), [2]);
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let thread = chat.thread(MAX).unwrap();
    let members = thread.local_messages(None, 20).await.unwrap();
    let all = LocalMessageSearch {
        chat: q.chat,
        root_id: q.root_id,
        ..Default::default()
    };
    assert_eq!(
        ids(&search(all).await.unwrap()),
        members
            .replies
            .iter()
            .map(|m| m.message_id)
            .collect::<Vec<_>>()
    );
    q.root_id = Some(2);
    assert!(search(q.clone()).await.unwrap().messages.is_empty());
    q.root_id = None;
    assert_eq!(ids(&search(q.clone()).await.unwrap()), [9, 8, 2]);
    q.kind = Some(ChatMessageKind::Photo);
    assert!(search(q.clone()).await.unwrap().messages.is_empty());
    q.kind = None;
    q.root_id = Some(MAX);
    db.apply_journal_page_fenced(
        OWNER,
        ROOM,
        &CacheOps {
            remove_messages: vec![(ROOM.into(), MAX)],
            ..Default::default()
        },
        51,
        0,
    )
    .unwrap();
    let hidden = search(q.clone()).await.unwrap();
    assert!(hidden.messages.is_empty() && hidden.older.is_none());
    assert!(thread.local_summary().await.unwrap().root.is_none());
    q.chat = None;
    assert!(search(q).await.is_err());
}

#[tokio::test]
async fn cancelled_search_does_not_consume_its_anchor_and_evicted_anchors_fail() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    put(&db, ROOM, &[message(4, 1), message(1, 2), message(9, 3)]);
    let search = |cursor| c.search_local_messages(Default::default(), cursor, 1);
    let cursor = search(None).await.unwrap().older;
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    tokio::select! {
        _ = HOLD.scope(gates.clone(), search(cursor.clone())) => panic!("not held"),
        _ = gates.0.notified() => (),
        _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("not selected"),
    }
    assert_eq!(ids(&search(cursor.clone()).await.unwrap()), [1]);
    for _ in 0..128 {
        search(None).await.unwrap();
    }
    assert!(search(cursor).await.is_err());
    let anchor = search(None).await.unwrap().older;
    put(&db, ROOM, &[message(2, 4)]);
    assert!(search(anchor).await.is_err());
    assert!(search(Some("not-a-local-token".into())).await.is_err());
}

#[tokio::test]
async fn bounded_search_walks_chats_and_rejects_changed_queries_clients_and_admissions() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let rows: Vec<_> = (1..=128)
        .map(|seq| p::Message {
            target: Some(canonical(DM).unwrap()),
            ..message(500 - seq, seq)
        })
        .collect();
    put(&db, DM, &rows);
    put(&db, ROOM, &[message(MAX, 900), message(1, 901)]);
    let q = LocalMessageSearch {
        text: MAX.to_string(),
        ..Default::default()
    };
    let first = c.search_local_messages(q.clone(), None, 10).await.unwrap();
    assert!(first.messages.is_empty() && first.older.is_some());
    let cursor = first.older;
    let other = offline(db.clone()).await;
    assert!(other
        .search_local_messages(q.clone(), cursor.clone(), 1)
        .await
        .is_err());
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(chat.local_message_page(cursor.clone(), 1).await.is_err());
    for changed in [
        LocalMessageSearch {
            kind: Some(ChatMessageKind::Text),
            ..q.clone()
        },
        LocalMessageSearch {
            sender_id: Some(7),
            ..q.clone()
        },
        LocalMessageSearch {
            chat: Some(ChatId::Room(7)),
            ..q.clone()
        },
        LocalMessageSearch {
            min_date: Some(0),
            ..q.clone()
        },
        LocalMessageSearch {
            max_date: Some(MAX),
            ..q.clone()
        },
        LocalMessageSearch::default(),
    ] {
        assert!(c
            .search_local_messages(changed, cursor.clone(), 1)
            .await
            .is_err());
    }
    let last = c
        .search_local_messages(q.clone(), cursor.clone(), 1)
        .await
        .unwrap();
    assert_eq!(ids(&last), [MAX]);
    assert!(last.older.is_none() && last.newer.is_none());
    let global = c
        .search_local_messages(Default::default(), None, 2)
        .await
        .unwrap();
    assert_eq!(ids(&global), [372, 373]);
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(c.search_local_messages(q, cursor, 1).await.is_err());
    assert!(chat.local_message(MAX).await.is_err());
}

#[tokio::test]
async fn held_pages_and_lookups_reject_independent_writer_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("messages.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    put(&writer, ROOM, &[message(MAX, 1), message(2, 2)]);
    let c = offline(Arc::new(open())).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    for n in 0..3 {
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), async {
            match n {
                0 => chat.local_message(MAX).await.map(|_| ()),
                1 => chat.local_message_page(None, 2).await.map(|_| ()),
                _ => c
                    .search_local_messages(Default::default(), None, 2)
                    .await
                    .map(|_| ()),
            }
        });
        let change = async {
            gates.0.notified().await;
            put(&writer, ROOM, &[message(3 + n, 3 + n)]);
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
    }
}

#[tokio::test]
async fn edits_floors_and_quarantine_change_all_disclosures_and_file_membership() {
    use tinkle_sdk_storage::updates::Transition;

    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = offline(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let photo = |revision, file_id| p::Message {
        body_revision: Some(revision),
        message: format!("caption {revision}"),
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id,
                ..Default::default()
            })),
        }),
        ..message(MAX, 1)
    };
    let check = async |expected: Option<(i64, i64)>| {
        let list = c.local_chats(1).await.unwrap();
        let preview = list.chats.first().and_then(|d| d.preview.as_ref());
        let lookup = chat.local_message(MAX).await.unwrap();
        let history = chat.local_message_page(None, 1).await.unwrap();
        let search = c
            .search_local_messages(Default::default(), None, 1)
            .await
            .unwrap();
        for body in [
            preview,
            lookup.messages[0].as_ref(),
            history.messages.first(),
            search.messages.first(),
        ] {
            assert_eq!(body.and_then(|m| m.body_revision.zip(m.file_id)), expected);
            if let Some((revision, _)) = expected {
                assert_eq!(body.unwrap().text, format!("caption {revision}"));
            } else {
                assert!(body.is_none());
            }
        }
        let refs = db.list_message_files(OWNER, ROOM, MAX).unwrap();
        assert_eq!(refs.len(), usize::from(expected.is_some()));
        assert_eq!(refs.first().map(|r| r.file_id), expected.map(|e| e.1));
    };
    put(&db, ROOM, &[photo(1, 71)]);
    check(Some((1, 71))).await;
    put(&db, ROOM, &[photo(2, 72)]);
    check(Some((2, 72))).await;
    db.apply_journal_page_fenced(
        OWNER,
        ROOM,
        &CacheOps {
            body_invalidations: vec![(ROOM.into(), MAX, 3)],
            ..Default::default()
        },
        50,
        0,
    )
    .unwrap();
    put(&db, ROOM, &[photo(2, 72)]);
    check(None).await;
    put(&db, ROOM, &[photo(3, 73)]);
    check(Some((3, 73))).await;
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
        id: 1,
    };
    pass.begin(&db).unwrap();
    let read = || pass.position(&db, "a").unwrap();
    read()
        .commit(&db, Transition::Cut(b"cut"), || true)
        .unwrap();
    read().commit(&db, Transition::Scanned, || true).unwrap();
    read().quarantine(&db, &[ROOM.into()], || true).unwrap();
    check(None).await;
}

#[tokio::test]
async fn connected_reads_including_misses_dispatch_no_message_calls() {
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    use tinkle_sdk_schema::methods;

    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone(), listener.local_addr().unwrap()).await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let (calls, mut received) = tokio::sync::mpsc::unbounded_channel();
    let accept = async {
        let (stream, _) = listener.accept().await.unwrap();
        support::accept_with_security(stream, security, move |req, _| {
            if !matches!(
                req.method.as_str(),
                methods::accountservice::GET_SESSIONS | methods::connectionservice::KEEP_ALIVE
            ) {
                calls.send(req.method).unwrap();
            }
            async {
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Payload(Vec::new())),
                    })),
                }
            }
        })
        .await
        .unwrap()
    };
    let (connected, _host) = tokio::join!(c.connect(), accept);
    connected.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    for expected in [0, 1] {
        if expected == 1 {
            put(&db, ROOM, &[message(MAX, 1)]);
        }
        let page = chat.local_message_page(None, 1).await.unwrap();
        assert_eq!(page.messages.len(), expected);
        let exact = chat.local_message(MAX).await.unwrap();
        assert_eq!(exact.messages[0].is_some(), expected == 1);
        let batch = chat.local_messages_by_id(vec![1, MAX]).await.unwrap();
        assert!(batch.messages[0].is_none());
        let search = c
            .search_local_messages(Default::default(), None, 2)
            .await
            .unwrap();
        assert_eq!(search.messages.len(), expected);
        assert_eq!(search.revision, page.revision);
    }
    assert!(c.is_connected().await && c.tracked_targets().await.is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(50));
    assert!(matches!(
        received.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    c.stop().await;
}
