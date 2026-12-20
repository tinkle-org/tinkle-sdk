use super::*;
use tinkle_sdk::{
    chats::{HistoryDeletionSelection as Selection, HistoryDeletionState::*},
    ChatId,
};
use tokio::time::{timeout, Duration};

fn progress(id: &str, completed: Option<bool>, count: u64) -> Outcome {
    Outcome::Payload(
        p::DeleteHistoryResponse {
            success: true,
            operation_id: id.into(),
            completed,
            processed_count: count,
            offset: if completed == Some(true) { 1 } else { 0 },
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn respond(calls: &mut Calls, expected: &[u8], outcome: Outcome) {
    let (req, reply) = timeout(Duration::from_secs(5), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(req.method, messagesservice::DELETE_HISTORY);
    assert_eq!(req.payload, expected);
    reply.send(outcome).unwrap();
}

#[tokio::test]
async fn cancel_reopen_offline_resume_exact_selection_and_finish_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, host, mut calls) = connect(&listener, &path).await;
    let chat = client.chat(ChatId::Room(42)).unwrap();
    let selection = Selection {
        max_id: i64::MAX,
        revoke: Some(true),
        min_date: Some(0),
        max_date: None,
    };
    for bad in [
        Selection {
            max_id: -1,
            ..selection
        },
        Selection {
            min_date: Some(-1),
            ..selection
        },
        Selection {
            min_date: Some(2),
            max_date: Some(1),
            ..selection
        },
    ] {
        assert!(matches!(
            chat.start_history_deletion(bad).await,
            Err(SendError::InvalidRequest)
        ));
    }
    assert!(chat.local_history_deletion().await.unwrap().is_none());
    assert!(calls.is_empty());
    let (saved, bytes) = {
        let send = chat.start_history_deletion(selection);
        tokio::pin!(send);
        let (req, reply) = tokio::select! {
            result = &mut send => panic!("unexpected result {result:?}"),
            call = calls.recv() => call.unwrap(),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("no dispatch"),
        };
        assert_eq!(req.method, messagesservice::DELETE_HISTORY);
        let saved = chat.local_history_deletion().await.unwrap().unwrap();
        assert_eq!(saved.selection, selection);
        assert_eq!(saved.processed_count, None);
        assert_eq!(saved.state, Pending);
        let sql = rusqlite::Connection::open(&path).unwrap();
        let (id, bytes): (String, Vec<u8>) = sql.query_row(
            "SELECT uuid,body FROM community_intent_v1 WHERE principal='user:42' AND slot='history/target:room:42'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(saved.operation_id, id);
        assert!(tinkle_sdk_schema::sync::session_id(&id));
        assert_eq!(bytes, req.payload);
        assert_eq!(
            p::DeleteHistoryRequest::decode(&*bytes).unwrap(),
            p::DeleteHistoryRequest {
                target: target(),
                max_id: i64::MAX,
                revoke: Some(true),
                min_date: Some(0),
                max_date: None,
                operation_id: id.clone(),
            }
        );
        assert!(matches!(
            chat.resume_history_deletion(id.clone()).await,
            Err(SendError::Busy)
        ));
        let repairs: i64 = sql
            .query_row("SELECT count(*) FROM message_repairs_v1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(repairs, 1);
        reply.send(progress(&id, Some(true), 7)).unwrap();
        (saved, bytes)
    }; // Drop the waiter before it can observe the completion.
    client.close().await;
    host.close().await;
    drop((client, chat));

    let offline = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
    );
    offline.set_principal_user_id(42).await;
    let chat = offline.chat(ChatId::Room(42)).unwrap();
    assert_eq!(
        chat.local_history_deletion().await.unwrap(),
        Some(saved.clone())
    );
    assert!(offline
        .chat(ChatId::User(42))
        .unwrap()
        .local_history_deletion()
        .await
        .unwrap()
        .is_none());
    drop((chat, offline));

    let (client, host, mut calls) = connect(&listener, &path).await;
    let chat = client.chat(ChatId::Room(42)).unwrap();
    let id = saved.operation_id;
    assert!(matches!(
        chat.start_history_deletion(selection).await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        chat.start_history_deletion(Selection {
            min_date: None,
            ..selection
        })
        .await,
        Err(SendError::Conflict)
    ));
    assert!(matches!(
        client.delete_own_history(42, target().unwrap()).await,
        Err(SendError::Conflict)
    ));
    let stale = "11111111-1111-4111-8111-111111111111";
    assert!(matches!(
        chat.resume_history_deletion(stale.into()).await,
        Err(SendError::Conflict)
    ));
    client.account().get_sessions().await.unwrap();
    assert!(calls.is_empty());
    let resume = || chat.resume_history_deletion(id.clone());
    let count = u64::MAX - 1;
    for _ in 0..2 {
        let (r, ()) = tokio::join!(
            resume(),
            respond(&mut calls, &bytes, progress(&id, Some(false), count))
        );
        let page = r.unwrap();
        assert_eq!(page.state, Pending);
        assert_eq!(page.processed_count, Some(count));
        assert!(calls.is_empty());
    }
    for invalid in [
        progress(stale, Some(true), u64::MAX),
        progress(&id, None, u64::MAX),
        progress(&id, Some(true), 0),
        progress(&id, Some(false), count - 1),
    ] {
        let (r, ()) = tokio::join!(resume(), respond(&mut calls, &bytes, invalid));
        assert!(matches!(r, Err(SendError::Conflict)));
        let saved = chat.local_history_deletion().await.unwrap().unwrap();
        assert_eq!(saved.state, Pending);
        assert_eq!(saved.processed_count, Some(count));
    }
    let (r, ()) = tokio::join!(
        resume(),
        respond(&mut calls, &bytes, progress(&id, Some(true), u64::MAX))
    );
    let done = r.unwrap();
    assert_eq!(done.state, Completed);
    assert_eq!(done.processed_count, Some(u64::MAX));
    assert_eq!(chat.local_history_deletion().await.unwrap(), Some(done));
    assert!(matches!(resume().await, Err(SendError::Conflict)));
    assert!(calls.is_empty());
    let sql = rusqlite::Connection::open(&path).unwrap();
    let repairs: i64 = sql.query_row("SELECT count(*) FROM message_repairs_v1 WHERE principal='user:42' AND target='target:room:42'", [], |r| r.get(0)).unwrap();
    assert_eq!(repairs, 1);
    let tombstones: i64 = sql
        .query_row("SELECT count(*) FROM message_tombstones", [], |r| r.get(0))
        .unwrap();
    assert_eq!(tombstones, 0);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn refused_continuations_preserve_ambiguous_and_confirmed_progress() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, mut host, mut calls) = connect(&listener, &path).await;
    let mut chat = client.chat(ChatId::User(17)).unwrap();
    let failure = |code: ErrorCode| {
        Outcome::Error(RpcError {
            code: code as i32,
            message: "sensitive server text".into(),
        })
    };
    let (result, bytes) = tokio::join!(chat.start_history_deletion(Selection::default()), async {
        let (req, reply) = calls.recv().await.unwrap();
        reply.send(failure(ErrorCode::DeadlineExceeded)).unwrap();
        req.payload
    });
    assert!(result.is_err());
    let id = p::DeleteHistoryRequest::decode(&*bytes)
        .unwrap()
        .operation_id;
    for count in [None, Some(u64::MAX)] {
        if let Some(n) = count {
            let (page, ()) = tokio::join!(
                chat.resume_history_deletion(id.clone()),
                respond(&mut calls, &bytes, progress(&id, Some(false), n))
            );
            assert_eq!(page.unwrap().state, Pending);
        }
        let saved = chat.local_history_deletion().await.unwrap().unwrap();
        assert_eq!(saved.operation_id, id);
        assert_eq!(saved.processed_count, count);
        assert_eq!(saved.state, Pending);
        for code in [ErrorCode::FailedPrecondition, ErrorCode::PermissionDenied] {
            let (result, ()) = tokio::join!(
                chat.resume_history_deletion(id.clone()),
                respond(&mut calls, &bytes, failure(code))
            );
            assert!(
                matches!(result, Err(SendError::Rpc(e)) if e.code() == code && !e.to_string().contains("sensitive"))
            );
            let replacement = Selection {
                revoke: Some(false),
                ..Default::default()
            };
            if code == ErrorCode::PermissionDenied {
                // Admission precedes inspecting the pending selection. Reopen the same cache
                // under fresh Returning authorization before checking conflict and progress.
                assert!(matches!(
                    chat.local_history_deletion().await,
                    Err(SendError::Rpc(TinkleError::Sync(_)))
                ));
                assert!(matches!(
                    chat.start_history_deletion(replacement).await,
                    Err(SendError::Rpc(TinkleError::Sync(_)))
                ));
                assert!(calls.is_empty());
                client.close().await;
                host.close().await;
                (client, host, calls) = connect(&listener, &path).await;
                chat = client.chat(ChatId::User(17)).unwrap();
            }
            assert!(matches!(
                chat.start_history_deletion(replacement).await,
                Err(SendError::Conflict)
            ));
            assert_eq!(
                chat.local_history_deletion().await.unwrap(),
                Some(saved.clone())
            );
            assert!(calls.is_empty());
        }
        let refused = p::DeleteHistoryResponse {
            operation_id: id.clone(),
            success: false,
            completed: Some(true),
            ..Default::default()
        };
        let (result, ()) = tokio::join!(
            chat.resume_history_deletion(id.clone()),
            respond(
                &mut calls,
                &bytes,
                Outcome::Payload(refused.encode_to_vec())
            )
        );
        assert!(matches!(result, Err(SendError::Conflict)));
        assert_eq!(chat.local_history_deletion().await.unwrap(), Some(saved));
    }
    let (result, ()) = tokio::join!(
        chat.resume_history_deletion(id.clone()),
        respond(&mut calls, &bytes, progress(&id, Some(true), u64::MAX))
    );
    assert_eq!(result.unwrap().state, Completed);
    let (result, ()) = tokio::join!(chat.start_history_deletion(Selection::default()), async {
        let (req, reply) = calls.recv().await.unwrap();
        let r = p::DeleteHistoryRequest::decode(&*req.payload).unwrap();
        assert_ne!(r.operation_id, id);
        reply
            .send(Outcome::Payload(
                p::DeleteHistoryResponse {
                    operation_id: r.operation_id,
                    success: false,
                    completed: Some(true),
                    processed_count: 789,
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
    });
    let rejected = result.unwrap();
    assert_eq!(rejected.state, Rejected);
    assert_eq!(rejected.processed_count, None);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn dropping_dispatched_deletion_requeues_repair_after_supervisor_drains_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, host, mut calls) = connect(&listener, &path).await;
    // The supervisor must be able to read while the deletion response is held.
    client.account().get_sessions().await.unwrap();
    let chat = client.chat(ChatId::Room(42)).unwrap();
    let mut deletion = Box::pin(chat.start_history_deletion(Selection::default()));
    let (request, held) = tokio::select! {
        result = &mut deletion => panic!("unexpected result {result:?}"),
        call = calls.recv() => call.unwrap(),
        _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("no dispatch"),
    };
    assert_eq!(request.method, messagesservice::DELETE_HISTORY);
    let saved = chat.local_history_deletion().await.unwrap().unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    let queued = || {
        sql.query_row(
            "SELECT deployment FROM message_repairs_v1 WHERE principal='user:42' AND target='target:room:42'",
            [], |r| r.get::<_, String>(0),
        )
    };
    let deployment = queued().unwrap();
    client.start(vec![]).await.unwrap();
    let drain = async |calls: &mut Calls| {
        let mut reads = 0;
        while reads < 2 {
            let (req, reply) = calls.recv().await.unwrap();
            if req.method == messagesservice::GET_DIALOGS {
                reply.send(Outcome::Payload(vec![])).unwrap();
                continue;
            }
            assert_eq!(queued().unwrap(), deployment);
            let payload = match req.method.as_str() {
                messagesservice::LIST_MESSAGE_CHANGES => {
                    let r = p::ListMessageChangesRequest::decode(&*req.payload).unwrap();
                    assert_eq!(r.target, target());
                    p::ListMessageChangesResponse {
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messagesservice::GET_HISTORY => {
                    let r = p::GetHistoryRequest::decode(&*req.payload).unwrap();
                    assert_eq!(r.target, target());
                    p::GetHistoryResponse {
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                other => panic!("unexpected RPC {other}"),
            };
            reply.send(Outcome::Payload(payload)).unwrap();
            reads += 1;
        }
        while !matches!(queued(), Err(rusqlite::Error::QueryReturnedNoRows)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(Duration::from_secs(5), drain(&mut calls))
        .await
        .unwrap();
    drop(deletion);
    let _ = held.send(progress(&saved.operation_id, Some(true), 9));
    timeout(Duration::from_secs(5), drain(&mut calls))
        .await
        .unwrap();
    assert_eq!(chat.local_history_deletion().await.unwrap(), Some(saved));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn failed_admission_and_late_completion_never_cross_owner_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, host, mut calls) = connect(&listener, &path).await;
    let chat = client.chat(ChatId::Room(42)).unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_start BEFORE INSERT ON community_intent_v1
         BEGIN SELECT RAISE(ABORT,'reject'); END;",
    )
    .unwrap();
    assert!(matches!(
        chat.start_history_deletion(Selection::default()).await,
        Err(SendError::Storage)
    ));
    assert!(chat.local_history_deletion().await.unwrap().is_none());
    assert!(calls.is_empty());
    sql.execute_batch("DROP TRIGGER fail_start").unwrap();
    let (result, ()) = tokio::join!(chat.start_history_deletion(Selection::default()), async {
        let (req, reply) = timeout(Duration::from_secs(5), calls.recv())
            .await
            .unwrap()
            .unwrap();
        let r = p::DeleteHistoryRequest::decode(&*req.payload).unwrap();
        assert_eq!((r.revoke, r.min_date, r.max_date), (None, None, None));
        client.set_principal_user_id(43).await;
        // The switch may already have closed the original socket.
        let _ = reply.send(progress(&r.operation_id, Some(true), 3));
    });
    assert!(result.is_err());
    assert!(chat.local_history_deletion().await.is_err());
    let pending: bool = sql
        .query_row(
            "SELECT principal='user:42' AND state='pending' AND processed IS NULL
             FROM history_deletion_v1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(pending);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}
