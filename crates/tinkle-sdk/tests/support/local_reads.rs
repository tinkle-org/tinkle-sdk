use super::*;
use tinkle_sdk::{local_reads::LocalContent, Storage};
use tinkle_sdk_storage::{CacheOps, DialogRow, MessageRow};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:42";

fn head(kind: &str, id: i64, top: i64) -> DialogRow {
    let target = p::Target {
        kind: Some(if kind == "user" {
            p::target::Kind::UserId(id)
        } else {
            p::target::Kind::ChatId(id)
        }),
    };
    DialogRow {
        peer_kind: kind.into(),
        peer_id: id,
        top_message: top,
        unread_count: 0,
        read_inbox_max_id: 0,
        read_outbox_max_id: 0,
        pinned: false,
        proto: p::Dialog {
            target: Some(target),
            top_message: top,
            ..Default::default()
        }
        .encode_to_vec(),
        origin_stream: String::new(),
        read_state_pending: false,
    }
}

#[tokio::test]
async fn local_dialog_aliases_share_absence_and_count_once_before_limit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        returning(),
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    put(
        &db,
        p::Message {
            target: target(),
            message_id: 7,
            from_id: 42,
            accept_seq: Some(1),
            message: "survives".into(),
            ..Default::default()
        },
    );
    db.upsert_dialog(OWNER, &head("user", 42, 1)).unwrap();
    db.upsert_dialog(OWNER, &head("room", 42, 20)).unwrap();
    db.upsert_dialog(OWNER, &head("chat", 42, 99)).unwrap();
    let page = || async {
        c.local_dialogs(42, 2)
            .await
            .unwrap()
            .into_iter()
            .map(|d| (d.target_key, d.top_message))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        page().await,
        [(ROOM.into(), 20), ("target:user:42".into(), 1)]
    );
    for spelling in ["room", "chat"] {
        db.confirm_dialog_absences(
            OWNER,
            &[("room".into(), 42)],
            &db.capture_dialog_scope(OWNER).unwrap(),
        )
        .unwrap();
        // Simulate a legacy writer touching the other physical key after confirmation.
        db.upsert_dialog_if_newer(
            OWNER,
            &DialogRow {
                origin_stream: ROOM.into(),
                ..head("chat", 42, 120)
            },
            Some(0),
        )
        .unwrap();
        assert_eq!(page().await, [("target:user:42".into(), 1)]);
        assert_eq!(
            c.local_history(42, ROOM.into(), 1).await.unwrap()[0].message_id,
            7
        );
        db.upsert_dialog(OWNER, &head(spelling, 42, 3)).unwrap();
        assert_eq!(
            page().await,
            [(ROOM.into(), 3), ("target:user:42".into(), 1)]
        );
        assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(1));
    }
}

#[tokio::test]
async fn local_read_pages_accept_two_mib_but_not_one_byte_more() {
    const MIB: usize = 1024 * 1024;
    for extra in [0, 1] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let c = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            returning(),
            db.clone(),
        );
        c.set_principal_user_id(42).await;
        for (i, size) in [700_000, 700_000, 2 * MIB - 1_400_000 + extra]
            .into_iter()
            .enumerate()
        {
            let mut h = head("room", i as i64 + 1, 1);
            let mut d = p::Dialog::decode(h.proto.as_slice()).unwrap();
            d.draft = Some(p::DraftMessage {
                message: "a".repeat(size),
                ..Default::default()
            });
            let overhead = d.encoded_len() - size;
            d.draft.as_mut().unwrap().message.truncate(size - overhead);
            h.proto = d.encode_to_vec();
            assert_eq!(h.proto.len(), size);
            db.upsert_dialog(OWNER, &h).unwrap();
        }
        for (i, size) in [MIB, MIB + extra].into_iter().enumerate() {
            let mut m = p::Message {
                target: target(),
                message_id: i as i64 + 1,
                from_id: 2,
                accept_seq: Some(i as i64 + 1),
                message: "b".repeat(size),
                ..Default::default()
            };
            let overhead = m.encoded_len() - size;
            m.message.truncate(size - overhead);
            assert_eq!(m.encoded_len(), size);
            put(&db, m);
        }
        let dialogs = c.local_dialogs(42, 3).await;
        let history = c.local_history(42, ROOM.into(), 2).await;
        if extra == 0 {
            assert_eq!(dialogs.unwrap().len(), 3);
            assert_eq!(history.unwrap().len(), 2);
        } else {
            assert!(dialogs.is_err());
            assert!(history.is_err());
            assert_eq!(c.local_dialogs(42, 2).await.unwrap().len(), 2);
            assert_eq!(c.local_history(42, ROOM.into(), 1).await.unwrap().len(), 1);
        }
    }
}

fn put(db: &Storage, message: p::Message) {
    db.apply_journal_page_fenced(
        OWNER,
        ROOM,
        &CacheOps {
            messages: vec![MessageRow {
                conversation_key: ROOM.into(),
                message_id: message.message_id,
                peer_kind: "room".into(),
                peer_id: 42,
                from_id: message.from_id,
                body: message.message.clone(),
                proto: message.encode_to_vec(),
                origin_stream: ROOM.into(),
                accept_seq: message.accept_seq,
                edit_date_secs: None,
                edit_date_nanos: None,
            }],
            ..Default::default()
        },
        message.accept_seq.unwrap(),
        0,
    )
    .unwrap();
}

#[tokio::test]
async fn late_local_reads_see_committed_rows_without_subscription_dial_or_cursor_write() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let path = tempfile::tempdir().unwrap();
    let path = path.path().join("cache.sqlite");
    let writer = Storage::open(path.to_str().unwrap()).unwrap();
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        Arc::new(Storage::open(path.to_str().unwrap()).unwrap()),
    );
    c.set_principal_user_id(42).await;
    assert!(c.local_dialogs(42, 1).await.unwrap().is_empty());
    assert!(c
        .local_history(42, ROOM.into(), 16)
        .await
        .unwrap()
        .is_empty());
    let dialog = p::Dialog {
        target: target(),
        top_message: 88,
        unread_reaction_count: Some(0),
        ..Default::default()
    };
    writer
        .upsert_dialog(
            OWNER,
            &DialogRow {
                peer_kind: "room".into(),
                peer_id: 42,
                top_message: 88,
                unread_count: 0,
                read_inbox_max_id: 0,
                read_outbox_max_id: 0,
                pinned: false,
                proto: dialog.encode_to_vec(),
                origin_stream: String::new(),
                read_state_pending: false,
            },
        )
        .unwrap();
    let message = |seq| p::Message {
        target: target(),
        from_id: 19,
        message_id: 100 - seq,
        accept_seq: Some(seq),
        message: "ordinary".into(),
        ..Default::default()
    };
    put(&writer, message(1));
    put(
        &writer,
        p::Message {
            media: Some(p::Media {
                media: Some(p::media::Media::Poll(p::Poll {
                    question: "Which?".into(),
                    ..Default::default()
                })),
            }),
            ..message(2)
        },
    );
    put(
        &writer,
        p::Message {
            media: Some(p::Media::default()),
            message: "not a fallback caption".into(),
            ..message(3)
        },
    );
    put(
        &writer,
        p::Message {
            ttl_period: 1,
            ..message(4)
        },
    );
    let dialogs = c.local_dialogs(42, 100).await.unwrap();
    assert_eq!(dialogs.len(), 1);
    assert_eq!(
        (
            dialogs[0].target_key.as_str(),
            dialogs[0].top_message,
            dialogs[0].unread_mention_count,
            dialogs[0].unread_reaction_count
        ),
        (ROOM, 88, None, Some(0))
    );
    let items = c.local_history(42, ROOM.into(), 16).await.unwrap();
    assert_eq!(
        items.iter().map(|m| m.message_id).collect::<Vec<_>>(),
        [97, 98, 99]
    );
    assert!(matches!(items[0].content, LocalContent::NotDisclosed));
    assert!(matches!(&items[1].content,LocalContent::PollQuestion(s) if s=="Which?"));
    assert!(matches!(&items[2].content,LocalContent::PlainText(s) if s=="ordinary"));
    assert_eq!(items[2].body_revision, None);
    assert!(c
        .local_history(42, "target:user:42".into(), 16)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(writer.load_journal(OWNER, ROOM).unwrap(), Some(4));
    assert!(matches!(listener.accept(),Err(e) if e.kind()==std::io::ErrorKind::WouldBlock));
}

#[tokio::test]
async fn local_reads_require_installed_owner_cache_and_canonical_bounded_queries() {
    let config = || support::config("127.0.0.1:1".parse().unwrap());
    let no_cache = Client::new(config(), returning(), InMemoryCursorStore::new());
    no_cache.set_principal_user_id(42).await;
    assert!(no_cache.local_dialogs(42, 1).await.is_err());
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let bootstrap = Client::new_sqlite(config(), support::source(), db.clone());
    bootstrap.set_principal_user_id(42).await;
    assert!(bootstrap.local_dialogs(42, 1).await.is_err());
    let c = Client::new_sqlite(config(), returning(), db);
    c.set_principal_user_id(42).await;
    for owner in [0, 43] {
        assert!(c.local_history(owner, ROOM.into(), 1).await.is_err());
    }
    for key in ["target:room:042", "target:user:-1", "room:42"] {
        assert!(c.local_history(42, key.into(), 1).await.is_err());
    }
    for limit in [0, 17] {
        assert!(c.local_history(42, ROOM.into(), limit).await.is_err());
    }
    for limit in [0, 101] {
        assert!(c.local_dialogs(42, limit).await.is_err());
    }
    c.set_principal_user_id(43).await;
    assert!(c.local_dialogs(43, 1).await.is_err()); // Principal alone is not the enrolled owner.
}

#[test]
fn local_read_in_flight_rejects_owner_aba_even_on_empty_cache() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let c = Client::new_sqlite(
                support::config("127.0.0.1:1".parse().unwrap()),
                returning(),
                Arc::new(Storage::open_in_memory().unwrap()),
            );
            c.set_principal_user_id(42).await;
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (entered, busy) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                let _ = wait.recv();
            });
            busy.await.unwrap();
            let read = c.local_dialogs(42, 1);
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            release.send(()).unwrap();
            worker.await.unwrap();
            c.set_principal_user_id(43).await;
            c.set_principal_user_id(42).await;
            assert!(read.await.is_err());
            assert!(c.local_dialogs(42, 1).await.unwrap().is_empty());
        });
}
