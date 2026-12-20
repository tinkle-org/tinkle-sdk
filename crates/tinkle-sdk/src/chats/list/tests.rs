use super::*;
use crate::{
    cache_projector::project_messages_to_ops, chats::snapshots::tests::HOLD,
    session_review_tests::support, ChatId, Enrollment, Storage, TrustSource,
};
use std::sync::Arc;
use tinkle_sdk_storage::{cloud::Pass, ChatRow, DialogRow, UserRow};
use tokio::sync::Notify;

const OWNER: &str = "user:42";

async fn client(db: Arc<Storage>) -> Client {
    client_at(db, "127.0.0.1:1".parse().unwrap()).await
}

async fn client_at(db: Arc<Storage>, addr: std::net::SocketAddr) -> Client {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        support::config(addr),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    );
    c.set_principal_user_id(42).await;
    c
}

fn head(kind: &str, id: i64, space_id: i64, pinned: bool) -> DialogRow {
    let key = if kind == "user" {
        ChatId::User(id)
    } else {
        ChatId::Room(id)
    }
    .key()
    .unwrap();
    let d = p::Dialog {
        target: Some(canonical(&key).unwrap()),
        top_message: i64::MAX,
        pinned,
        space_id,
        unread_mention_count: Some(0),
        ..Default::default()
    };
    DialogRow {
        peer_kind: kind.into(),
        peer_id: id,
        top_message: d.top_message,
        unread_count: 0,
        read_inbox_max_id: 0,
        read_outbox_max_id: 0,
        pinned,
        read_state_pending: true,
        origin_stream: String::new(),
        proto: d.encode_to_vec(),
    }
}

fn room(db: &Storage, chat_id: i64, title: &str) {
    db.upsert_chat(
        OWNER,
        &ChatRow {
            chat_id,
            proto: p::Chat {
                chat_id,
                title: title.into(),
                ..Default::default()
            }
            .encode_to_vec(),
        },
    )
    .unwrap();
}

fn keys(page: &LocalChatPage) -> Vec<&str> {
    page.chats
        .iter()
        .map(|item| item.target_key.as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connected_reads_do_not_fetch_and_only_foreground_exhaustion_confirms_empty() {
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    use tinkle_sdk_schema::methods;
    use tokio::{
        sync::mpsc,
        time::{timeout, Duration},
    };

    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = client_at(
        Arc::new(Storage::open_in_memory().unwrap()),
        listener.local_addr().unwrap(),
    )
    .await;
    let (tx, mut calls) = mpsc::channel(8);
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let payload = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => vec![],
                        GET_DIALOGS => {
                            let d = p::GetDialogsRequest::decode(req.payload.as_slice()).unwrap();
                            let next_cursor = d.cursor.is_none().then(|| "older".into());
                            tx.send((req.method, d.cursor)).await.unwrap();
                            p::GetDialogsResponse {
                                next_cursor,
                                ..Default::default()
                            }
                            .encode_to_vec()
                        }
                        _ => {
                            tx.send((req.method, None)).await.unwrap();
                            vec![]
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(Outcome::Payload(payload)),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    c.connect().await.unwrap();
    let host = server.await.unwrap();
    let summary = c.chat(ChatId::Room(7)).unwrap();
    for page in [
        c.local_chat_page(Some(0), None, 1).await.unwrap(),
        c.search_local_chats("test".into(), None, None, 1)
            .await
            .unwrap(),
        summary.local_summary().await.unwrap(),
    ] {
        assert_eq!(page.coverage, LocalCoverage::Unknown);
        assert!(page.chats.is_empty());
    }
    assert!(calls.try_recv().is_err());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    c.start_foreground_sync().await.unwrap();
    timeout(Duration::from_secs(5), async {
        for expected in [None, Some("older".to_string())] {
            loop {
                let (method, cursor) = calls.recv().await.unwrap();
                if method == GET_DIALOGS {
                    assert_eq!(cursor, expected);
                    break;
                }
            }
        }
        loop {
            revisions.next().await.unwrap().unwrap();
            if summary
                .local_summary()
                .await
                .is_ok_and(|page| page.coverage == LocalCoverage::Complete)
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn offline_keyset_handles_aliases_ties_unknown_dates_and_exact_heads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    for (kind, id, nanos) in [("room", 4, 1), ("room", 7, 2), ("user", 7, 2)] {
        let row = head(kind, id, 0, false);
        let key = format!("target:{kind}:{id}");
        let m = p::Message {
            target: Some(canonical(&key).unwrap()),
            message_id: i64::MAX,
            accept_seq: Some(1),
            from_id: 8,
            message: key.clone(),
            date: Some(prost_types::Timestamp { seconds: -1, nanos }),
            ..Default::default()
        };
        let ops = project_messages_to_ops(&key, &[m], &Default::default()).unwrap();
        db.apply_journal_page_fenced(OWNER, &key, &ops, 33, 0)
            .unwrap();
        db.upsert_dialog(OWNER, &row).unwrap();
    }
    for row in [
        head("chat", 7, 9, true),
        head("chat", 1, 9, false),
        head("user", i64::MAX, i64::MAX, false),
        head("user", 3, 0, true),
    ] {
        db.upsert_dialog(OWNER, &row).unwrap();
    }
    let expected = [
        "target:user:3",
        "target:room:7",
        "target:user:7",
        "target:room:4",
        "target:room:1",
        "target:user:9223372036854775807",
    ];
    let mut cursor = None;
    for key in expected {
        let page = c.local_chat_page(None, cursor, 1).await.unwrap();
        assert_eq!(keys(&page), [key]);
        assert_eq!(page.coverage, LocalCoverage::Partial);
        cursor = page.next;
    }
    assert!(cursor.is_none());
    assert_eq!(
        keys(&c.local_chat_page(Some(9), None, 1).await.unwrap()),
        [expected[4]]
    );
    assert_eq!(
        keys(&c.local_chat_page(Some(0), None, 10).await.unwrap()),
        expected[..4]
    );
    let summary = c
        .chat(ChatId::Room(7))
        .unwrap()
        .local_summary()
        .await
        .unwrap();
    assert_eq!(keys(&summary), [expected[1]]);
    let item = &summary.chats[0];
    assert_eq!(item.preview.as_ref().unwrap().text, expected[1]);
    assert_eq!(
        (
            item.unread_mention_count,
            item.unread_reaction_count,
            item.read_outbox_max_id
        ),
        (Some(0), None, None)
    );
    let missing = c
        .chat(ChatId::User(i64::MAX))
        .unwrap()
        .local_summary()
        .await
        .unwrap();
    assert!(missing.chats[0].preview.is_none());
    assert_eq!(missing.chats[0].space_id, i64::MAX);
    assert_eq!(missing.revision, summary.revision);
    db.confirm_dialog_absences(
        OWNER,
        &[("room".into(), 7)],
        &db.capture_dialog_scope(OWNER).unwrap(),
    )
    .unwrap();
    assert!(c
        .chat(ChatId::Room(7))
        .unwrap()
        .local_summary()
        .await
        .unwrap()
        .chats
        .is_empty());
    assert_eq!(db.load_journal(OWNER, expected[1]).unwrap(), Some(33));
    assert!(!c.is_connected().await && c.tracked_targets().await.is_empty());
}

#[tokio::test]
async fn exact_reads_skip_unrelated_damage_and_do_not_replace_a_missing_head() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let key = ChatId::Room(7).key().unwrap();
    let old = p::Message {
        target: Some(canonical(&key).unwrap()),
        message_id: i64::MAX - 1,
        accept_seq: Some(1),
        from_id: 8,
        message: "older".into(),
        ..Default::default()
    };
    let ops = project_messages_to_ops(&key, &[old], &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, &key, &ops, 33, 0)
        .unwrap();
    db.upsert_dialog(OWNER, &head("room", 7, 0, false)).unwrap();
    let mut corrupt = head("user", 7, 0, true);
    corrupt.proto = vec![0xff];
    db.upsert_dialog(OWNER, &corrupt).unwrap();
    assert!(c.local_chat_page(None, None, 1).await.is_err());
    assert!(c
        .chat(ChatId::User(7))
        .unwrap()
        .local_summary()
        .await
        .is_err());
    let summary = c
        .chat(ChatId::Room(7))
        .unwrap()
        .local_summary()
        .await
        .unwrap();
    assert_eq!(keys(&summary), [key]);
    assert!(summary.chats[0].preview.is_none());
    assert_eq!(
        keys(&c.local_chat_page(Some(0), None, 1).await.unwrap()),
        keys(&summary)
    );
}

#[tokio::test]
async fn sparse_search_uses_peer_fields_and_rejects_stale_or_foreign_tokens() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    for id in 1..=514 {
        db.upsert_dialog(OWNER, &head("room", id, 0, false))
            .unwrap();
    }
    for id in [513, 514] {
        room(&db, id, "École_%");
    }
    let query = "éCOLE_%";
    let search = |cursor| c.search_local_chats(query.into(), None, cursor, 1);
    let empty = search(None).await.unwrap();
    assert!(empty.chats.is_empty() && empty.next.is_some());
    let hit = search(empty.next).await.unwrap();
    assert_eq!(keys(&hit), ["target:room:513"]);
    let token = hit.next;
    assert_eq!(
        keys(&search(token.clone()).await.unwrap()),
        ["target:room:514"]
    );
    assert!(c.local_chat_page(None, token.clone(), 1).await.is_err());
    assert!(c
        .search_local_chats("%".into(), None, token.clone(), 1)
        .await
        .is_err());
    assert!(c
        .search_local_chats(query.into(), Some(0), token.clone(), 1)
        .await
        .is_err());
    assert!(client(db.clone())
        .await
        .search_local_chats(query.into(), None, token.clone(), 1)
        .await
        .is_err());
    room(&db, 514, "Renamed");
    assert!(search(token).await.is_err());
    db.upsert_dialog(OWNER, &head("user", 9, 2, false)).unwrap();
    let user = |user_type| {
        db.upsert_user(
            OWNER,
            &UserRow {
                user_id: 9,
                proto: p::User {
                    user_type: Some(user_type),
                }
                .encode_to_vec(),
            },
        )
        .unwrap()
    };
    user(p::user::UserType::Data(p::user::UserData {
        id: 9,
        name: Some("École_%".into()),
        username: Some("alias".into()),
        phone_number: Some("12345".into()),
        ..Default::default()
    }));
    let filtered = |q: &str| c.search_local_chats(q.into(), Some(2), None, 2);
    assert_eq!(keys(&filtered(query).await.unwrap()), ["target:user:9"]);
    assert_eq!(keys(&filtered("alias").await.unwrap()), ["target:user:9"]);
    assert!(filtered("12345").await.unwrap().chats.is_empty());
    user(p::user::UserType::Empty(p::user::Empty { id: 9 }));
    assert!(filtered(query).await.unwrap().chats.is_empty());
    assert!(filtered("alias").await.unwrap().chats.is_empty());
    assert!(filtered(" ").await.is_err());
    assert!(c.local_chat_page(Some(-1), None, 1).await.is_err());
    assert!(c.local_chat_page(None, None, 101).await.is_err());
    assert!(c
        .local_chat_page(None, Some("socket".into()), 1)
        .await
        .is_err());
}

#[tokio::test]
async fn coverage_is_not_local_exhaustion_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let c = client(db.clone()).await;
    let source = c.enrollment_trust().await.outbox_namespace();
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: 0,
        id: 1,
    };
    pass.begin(&db).unwrap();
    let read = || c.local_chat_page(None, None, 1);
    assert_eq!(read().await.unwrap().coverage, LocalCoverage::Unknown);
    pass.discover_dialogs(&db, &source, &[], true, true, 0)
        .unwrap();
    let partial = read().await.unwrap();
    assert_eq!(partial.coverage, LocalCoverage::Partial);
    assert!(partial.next.is_none());
    pass.discover_dialogs(&db, &source, &[], false, false, 0)
        .unwrap();
    let empty = read().await.unwrap();
    assert_eq!(empty.coverage, LocalCoverage::Complete);
    assert!(empty.revision > partial.revision && empty.chats.is_empty());
    for id in [1, 2] {
        db.upsert_dialog(OWNER, &head("room", id, 0, false))
            .unwrap();
    }
    assert_eq!(read().await.unwrap().coverage, LocalCoverage::Partial);
    let members = [("target:room:1".into(), 0), ("target:room:2".into(), 0)];
    pass.discover_dialogs(&db, &source, &members[..1], true, false, 0)
        .unwrap();
    let omitted = read().await.unwrap();
    assert!(omitted.next.is_some() && omitted.coverage == LocalCoverage::Partial);
    pass.discover_dialogs(&db, &source, &members[..1], true, true, 0)
        .unwrap();
    pass.discover_dialogs(&db, &source, &members[1..], false, false, 1)
        .unwrap();
    let all = read().await.unwrap();
    assert!(all.next.is_some() && all.coverage == LocalCoverage::Complete);
    drop(c);
    drop(db);
    let db = open();
    let c = client(db.clone()).await;
    assert_eq!(
        c.local_chat_page(Some(1), None, 1).await.unwrap().coverage,
        LocalCoverage::Complete
    );
    assert!(c.local_chat_page(None, all.next, 1).await.is_err());
    db.upsert_dialog(OWNER, &head("room", 2, 1, false)).unwrap();
    let moved = c.local_chat_page(Some(1), None, 1).await.unwrap();
    assert_eq!(moved.coverage, LocalCoverage::Partial);
    assert_eq!(keys(&moved), ["target:room:2"]);
}

#[tokio::test]
async fn held_reads_cannot_publish_through_rename_cancellation_or_readmission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let c = client(Arc::new(open())).await;
    let db = open();
    for id in [1, 2] {
        db.upsert_dialog(OWNER, &head("room", id, 0, false))
            .unwrap();
        room(&db, id, "before");
    }
    let chat = c.chat(ChatId::Room(1)).unwrap();
    let selected = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let hold = || (selected.clone(), resume.clone());
    let read = HOLD.scope(hold(), c.search_local_chats("before".into(), None, None, 1));
    tokio::pin!(read);
    tokio::select! {
        _ = &mut read => panic!("selection did not reach the delivery fence"),
        _ = selected.notified() => {}
    }
    room(&db, 1, "after");
    resume.notify_one();
    assert!(read.await.is_err());
    let token = c.local_chat_page(None, None, 1).await.unwrap().next;
    tokio::select! {
        _ = HOLD.scope(hold(), c.local_chat_page(None, token.clone(), 1)) => panic!("published held page"),
        _ = selected.notified() => {}
    }
    assert_eq!(
        keys(&c.local_chat_page(None, token.clone(), 1).await.unwrap()),
        ["target:room:2"]
    );
    db.upsert_dialog(OWNER, &head("room", 2, 2, true)).unwrap();
    assert!(c.local_chat_page(None, token, 1).await.is_err());
    let token = c.local_chat_page(None, None, 1).await.unwrap().next;
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(chat.local_summary().await.is_err());
    assert!(c.local_chat_page(None, token, 1).await.is_err());
}
