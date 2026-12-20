use super::*;

fn seed(db: &Storage, id: i64) {
    let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &body(id, 1)).unwrap();
    db.hydrate_messages_fenced(OWNER, ROOM, &ops, &scope)
        .unwrap();
}

async fn edit(c: &Client) {
    c.messages()
        .edit_message(p::EditMessageRequest {
            target: target(),
            message_id: 8,
            message: Some("updated".into()),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn send_notification(host: &syntra_net::tcp::HostHandle, name: &str, value: impl Message) {
    host.host
        .notify(
            prost_types::Any {
                type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                value: value.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
}

async fn notify(c: &Client, host: &syntra_net::tcp::HostHandle, name: &str, value: impl Message) {
    let mgr = c.live_mgr().await.unwrap();
    let before = mgr.cloud_hints.load(Ordering::SeqCst);
    send_notification(host, name, value).await;
    timeout(PAGE_TIME, async {
        while mgr.cloud_hints.load(Ordering::SeqCst) == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn access() -> p::ConversationAccessChanged {
    p::ConversationAccessChanged { target: target() }
}

#[tokio::test]
async fn dm_sender_is_checked_for_reply_and_live_disclosures() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let key = "target:user:7";
    let dm = |id, from_id| p::Message {
        target: Some(parse_target_key(key).unwrap()),
        from_id,
        ..body(id, 1)
    };
    let entries = [dm(1, 8), dm(2, 42)]
        .into_iter()
        .map(|message| p::Update {
            change: Some(Change::MessageEdited(p::MessageEdited {
                message: Some(message),
            })),
        })
        .collect();
    let (c, host, _) = fixture(db.clone(), entries, Arc::default()).await;
    edit(&c).await;
    assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [2]);
    // The valid notification is a barrier for the preceding rejected one.
    let add = |message| p::MessageAdded {
        message: Some(message),
    };
    send_notification(&host, "MessageAdded", add(dm(3, 8))).await;
    notify(&c, &host, "MessageAdded", add(dm(4, 7))).await;
    assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [2, 4]);
    c.close().await;
    host.close().await;
}

fn removal(id: i64) -> p::MessagesRemoved {
    p::MessagesRemoved {
        target: target(),
        removals: vec![p::MessageRemoval {
            message_id: id,
            scope: 1,
            message_revision: None,
        }],
    }
}

#[tokio::test]
async fn busy_cache_allows_handshake_but_queued_bodies_only_request_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    seed(&db, 5);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
        id: 1,
    };
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    let store = db.clone();
    let writer = tokio::task::spawn_blocking(move || pass.begin(&store));
    timeout(Duration::from_secs(2), async {
        while db.try_capture_live_message_scope(OWNER).unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let connect = c.connect();
    tokio::pin!(connect);
    let host = timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = &mut connect => panic!("installed before cache binding: {result:?}"),
            host = crate::session_review_tests::accept_returning(&listener) => host,
        }
    })
    .await
    .unwrap();
    host.host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.MessageAdded".into(),
                value: p::MessageAdded {
                    message: Some(body(7, 99)),
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    sql.execute_batch("ROLLBACK").unwrap();
    writer.await.unwrap().unwrap();
    timeout(PAGE_TIME, connect).await.unwrap().unwrap();
    let deployment = c.recipient_deployment().await.unwrap();
    let mgr = c.live_mgr().await.unwrap();
    timeout(PAGE_TIME, async {
        while mgr.cloud_hints.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [5]);
    notify(&c, &host, "MessagesRemoved", removal(5)).await;
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    notify(&c, &host, "ConversationAccessChanged", access()).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_access_alone_purges_and_old_socket_cannot_supply_restored_bodies() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    db.save_journal(OWNER, ROOM, 31).unwrap();
    let (c, host, reads) = connected(db.clone()).await;
    notify(&c, &host, "ConversationAccessChanged", access()).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(31));
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while !db.stream_state(OWNER, ROOM).unwrap().valid {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().contains(&8));
    let add = p::MessageAdded {
        message: Some(body(7, 99)),
    };
    notify(&c, &host, "MessageAdded", add).await;
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&7));
    let edit = p::MessageEdited {
        message: Some(body(7, 100)),
    };
    notify(&c, &host, "MessageEdited", edit).await;
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&7));
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_access_alone_is_target_scoped_and_fences_inflight_reads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    let held = db.capture_message_scope(OWNER, ROOM).unwrap();
    let reply = vec![p::Update {
        change: Some(Change::ConversationAccessChanged(access())),
    }];
    let (c, host, reads) = fixture(db.clone(), reply, Arc::default()).await;
    edit(&c).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.stream_state("user:43", ROOM).unwrap().valid);
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &body(7, 2)).unwrap();
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &ops, &held)
        .is_err());
    assert!(db.save_journal(OWNER, ROOM, 70).is_err());
    let mut other = body(4, 1);
    let room = "target:room:8";
    other.target = Some(parse_target_key(room).unwrap());
    notify(
        &c,
        &host,
        "MessageAdded",
        p::MessageAdded {
            message: Some(other),
        },
    )
    .await;
    assert_eq!(db.cached_message_ids(OWNER, room).unwrap(), [4]);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_typed_reply_cannot_suppress_access_or_terminal_removal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, 7);
    let mut entries = vec![mixed()[0].clone(); 101];
    entries.push(p::Update {
        change: Some(Change::ConversationAccessChanged(access())),
    });
    entries.push(p::Update {
        change: Some(Change::MessagesRemoved(removal(5))),
    });
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, _) = fixture(db.clone(), entries, edits.clone()).await;
    edit(&c).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while !db.cached_message_ids(OWNER, ROOM).unwrap().contains(&6) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!db.cached_message_ids(OWNER, ROOM).unwrap().contains(&5));
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_deletion_during_rebuild_survives_revalidation() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, _) = connected(db.clone()).await;
    db.mark_rebuild(OWNER, ROOM).unwrap();
    notify(&c, &host, "MessagesRemoved", removal(7)).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    db.save_journal(OWNER, ROOM, 4).unwrap();
    seed(&db, 7);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_body_write_preserves_removals_and_repair_on_reopen_without_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db, 5);
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_body BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, _) = fixture(db.clone(), mixed(), edits.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    edit(&c).await;
    c.close().await;
    host.close().await;
    sql.execute_batch("DROP TRIGGER reject_body").unwrap();
    drop((c, db, sql));
    let db = open();
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    let (c, host, _) = fixture(db.clone(), mixed(), edits.clone()).await;
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_primary_queue_hides_deletion_until_durable_retry_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    seed(&db, 5);
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_queue BEFORE INSERT ON message_repairs_v1 BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
    let (c, host, _) = connected(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    notify(&c, &host, "MessagesRemoved", removal(5)).await;
    assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    c.close().await;
    host.close().await;
    sql.execute_batch("DROP TRIGGER reject_queue").unwrap();
    drop((sql, c, db));
    let db = open();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
    let (c, host, _) = connected(db.clone()).await;
    c.start(Vec::new()).await.unwrap();
    timeout(PAGE_TIME, async {
        while db.message_repairs_pending(OWNER, &deployment).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ids = db.cached_message_ids(OWNER, ROOM).unwrap();
    assert!(ids.contains(&6) && ids.contains(&8) && !ids.contains(&5));
    c.close().await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_generation_cannot_quarantine_or_remove_in_replacement() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, _) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let old = c
        .for_application_scope(c.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let mgr = old.live_mgr().await.unwrap();
    let proof = old.live_message_scope(Some(42)).await.unwrap();
    c.close().await;
    host.close().await;
    let (c, host, _) = connected(db.clone()).await;
    seed(&db, 7);
    let changes = [
        Change::ConversationAccessChanged(access()),
        Change::MessagesRemoved(removal(7)),
    ]
    .map(|change| p::Update {
        change: Some(change),
    });
    timeout(PAGE_TIME, old.apply_message_updates(proof, &changes, &mgr))
        .await
        .unwrap();
    assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [7]);
    assert!(!db
        .message_repairs_pending(OWNER, &c.recipient_deployment().await.unwrap())
        .unwrap());
    c.close().await;
    host.close().await;
}
