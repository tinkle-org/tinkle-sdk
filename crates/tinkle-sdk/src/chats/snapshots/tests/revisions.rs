use super::*;
use crate::chats::{ChatRevision, ChatRevisionSubscription};
use tokio::time::timeout;

mod metadata;

async fn next(observer: &ChatRevisionSubscription) -> Option<ChatRevision> {
    timeout(Duration::from_secs(3), observer.next())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn coalesces_commits_between_pulls_without_dial_tracking_or_replay() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    assert!(c.subscribe_chat_revisions(0).await.is_err());
    assert!(c.subscribe_chat_revisions(43).await.is_err());
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(next(&observer).await, Some(ChatRevision { revision: 0 }));
    for seq in 1..=10 {
        put(&db, &[message(seq)]);
    }
    let expected = c
        .chat_history_snapshot(42, ROOM.into(), 1)
        .await
        .unwrap()
        .revision;
    assert!(expected > 0);
    assert_eq!(next(&observer).await.unwrap().revision, expected);
    let late = c.subscribe_chat_revisions(42).await.unwrap();
    let job = OutgoingJob {
        job_id: "local".into(),
        source: support::trust().outbox_namespace(),
        target_key: ROOM.into(),
        method: rpc::SEND_MESSAGE.into(),
        payload: vec![0xff],
        state: OutgoingState::Prepared,
        revision: 0,
        response: vec![],
        last_outcome: None,
        cache_generation: 0,
        cache_incarnation: 0,
    };
    db.insert_outgoing(OWNER, &job).unwrap();
    let list = c.chat_list_snapshot(42, 1).await.unwrap();
    assert!(list.revision > expected);
    assert_eq!(next(&late).await.unwrap().revision, list.revision);
    late.stop();
    assert_eq!(next(&observer).await.unwrap().revision, list.revision);
    db.upsert_dialog("user:43", &dialog("user", 1)).unwrap();
    assert!(timeout(Duration::from_millis(50), observer.next())
        .await
        .is_err());
    assert_eq!(
        db.list_outgoing(OWNER, &job.source).unwrap()[0].state,
        OutgoingState::Prepared
    );
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(50));
    assert!(c.tracked_targets().await.is_empty());
    assert!(matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
}

#[tokio::test]
async fn commit_between_unchanged_read_and_wait_is_not_lost() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(next(&observer).await.unwrap().revision, 0);
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let read = HOLD.scope(gates.clone(), observer.next());
    let change = async {
        gates.0.notified().await;
        db.upsert_dialog(OWNER, &dialog("room", 1)).unwrap();
        gates.1.notify_one();
    };
    // Don't let the independent-connection fallback mask a missed local wake.
    let (result, ()) = timeout(Duration::from_millis(200), async {
        tokio::join!(read, change)
    })
    .await
    .unwrap();
    assert_eq!(
        result.unwrap().unwrap().revision,
        c.chat_list_snapshot(42, 1).await.unwrap().revision
    );
}

#[tokio::test]
async fn cancelled_pull_keeps_revision_and_concurrent_pull_never_queues() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    put(&db, &[message(1)]);
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    {
        let held = HOLD.scope(gates.clone(), observer.next());
        tokio::pin!(held);
        tokio::select! {
            _ = gates.0.notified() => {},
            result = &mut held => panic!("escaped barrier: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("probe stalled"),
        }
        assert!(matches!(
            futures_util::poll!(std::pin::pin!(observer.next())),
            std::task::Poll::Ready(Err(TinkleError::Subscription(_)))
        ));
    }
    assert_eq!(
        next(&observer).await.unwrap().revision,
        c.chat_list_snapshot(42, 1).await.unwrap().revision
    );
    let mut waiting = Box::pin(observer.next());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    observer.stop();
    observer.stop();
    assert_eq!(
        timeout(Duration::from_millis(100), waiting)
            .await
            .unwrap()
            .unwrap(),
        None
    );
    assert_eq!(next(&observer).await, None);
}

#[tokio::test]
async fn independent_writer_wakes_by_probe_and_wipe_rejects_held_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    let c = client(Arc::new(open())).await;
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(next(&observer).await.unwrap().revision, 0);
    for wipe in [false, true] {
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        if wipe {
            put(&writer, &[message(2)]);
        }
        let read = HOLD.scope(gates.clone(), next(&observer));
        let change = async {
            gates.0.notified().await;
            if wipe {
                writer.clear_principal(OWNER).unwrap();
                writer.upsert_dialog(OWNER, &dialog("room", 3)).unwrap();
            } else {
                put(&writer, &[message(1)]);
            }
            gates.1.notify_one();
        };
        let (result, ()) = tokio::join!(read, change);
        if wipe {
            assert_eq!(result, None);
            assert_eq!(next(&observer).await, None);
        } else {
            assert_eq!(
                result.unwrap().revision,
                c.chat_list_snapshot(42, 1).await.unwrap().revision
            );
        }
    }
}

#[tokio::test]
async fn owner_aba_replacement_close_drop_and_logout_are_terminal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let old = c.subscribe_chat_revisions(42).await.unwrap();
    c.set_principal_user_id(43).await;
    assert!(c.subscribe_chat_revisions(43).await.is_err());
    c.set_principal_user_id(42).await;
    assert_eq!(next(&old).await, None);
    let old = c.subscribe_chat_revisions(42).await.unwrap();
    c.replace_trust_source(returning()).await.unwrap();
    c.set_principal_user_id(42).await;
    assert_eq!(next(&old).await, None);
    let old = c.subscribe_chat_revisions(42).await.unwrap();
    c.close().await;
    assert_eq!(next(&old).await, None);
    let old = c.subscribe_chat_revisions(42).await.unwrap();
    drop(c);
    assert_eq!(next(&old).await, None);
    let c = client(db).await;
    let old = c.subscribe_chat_revisions(42).await.unwrap();
    assert!(next(&old).await.is_some());
    let mut waiting = Box::pin(old.next());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    c.authorization
        .sign_out(crate::SessionSignOutReason::SelfLogout);
    assert_eq!(
        timeout(Duration::from_millis(100), waiting)
            .await
            .unwrap()
            .unwrap(),
        None
    );
    assert!(c.subscribe_chat_revisions(42).await.is_err());
}
