//! The host outlives the client process. No socket teardown or finalizer runs in the child.
use super::*;
use crate::{recent_reactions::RecentReaction, session_review_tests::support, ChatId};
use rusqlite::Connection;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods::{accountservice::GET_SESSIONS, messagesservice as rpc};
use tokio::{net::TcpListener, sync::mpsc};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const EXIT: i32 = 76;
const CHILD: &str = "TINKLE_MESSAGE_EXIT_CACHE";

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

fn body(method: &str, revision: i64) -> p::Message {
    let mut m = p::Message {
        target: Some(parse_target_key(ROOM).unwrap()),
        message_id: 5,
        from_id: 42,
        accept_seq: Some(8),
        body_revision: Some(revision),
        message: "fixture".into(),
        ..Default::default()
    };
    if method == rpc::SEND_VOTE || method == rpc::CLOSE_POLL {
        let answers: Vec<_> = [1u8, 2]
            .into_iter()
            .map(|i| p::PollAnswer {
                text: i.to_string(),
                option: vec![i].into(),
            })
            .collect();
        let voted = method == rpc::SEND_VOTE && revision == 2;
        let results = answers
            .iter()
            .map(|a| {
                let chosen = voted && a.option[0] == 2;
                p::PollAnswerResult {
                    option: a.option.clone(),
                    chosen,
                    voters: i32::from(chosen),
                    ..Default::default()
                }
            })
            .collect();
        m.media = Some(p::Media {
            media: Some(p::media::Media::Poll(p::Poll {
                id: 91,
                question: "Which?".into(),
                answers,
                closed: method == rpc::CLOSE_POLL && revision == 2,
                results: Some(p::PollResults {
                    total_voters: i32::from(voted),
                    results,
                }),
                ..Default::default()
            })),
        });
    } else if method == rpc::SEND_REACTION && revision == 2 {
        m.reactions = Some(p::MessageReactions {
            message_id: 5,
            ..Default::default()
        });
    }
    m
}

async fn client(db: Arc<Storage>, port: u16) -> Client {
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let mut trust = support::trust();
    if let Ok(pin) = std::env::var("TINKLE_MESSAGE_EXIT_PUBLIC_PIN") {
        trust.server_public_key = serde_json::from_str(&pin).unwrap();
    }
    let c = Client::new_sqlite(
        support::config(([127, 0, 0, 1], port).into()),
        TrustSource::Returning { trust, enrollment },
        db,
    );
    c.set_principal_user_id(42).await;
    c
}

fn count(sql: &Connection, table: &str) -> i64 {
    sql.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
#[ignore = "launched by the process exit probes"]
async fn exit_child() {
    let path = std::env::var(CHILD).unwrap();
    let method = std::env::var("TINKLE_MESSAGE_EXIT_METHOD").unwrap();
    let port = std::env::var("TINKLE_MESSAGE_EXIT_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let db = Arc::new(Storage::open(&path).unwrap());
    let sql = Connection::open(&path).unwrap();
    let block_hide = std::env::var_os("TINKLE_BLOCK_HIDE").is_some();
    let c = client(db.clone(), port).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let ops = crate::cache_projector::project_message_to_ops(ROOM, &body(&method, 1)).unwrap();
    for p in [OWNER, "user:43"] {
        db.apply_journal_page_fenced(p, ROOM, &ops, 17, 0).unwrap();
    }
    sql.execute(
        "INSERT INTO recipient_updates_v1 VALUES('user:42',?,1,X'55',0,0,0,0,0)",
        [&deployment],
    )
    .unwrap();
    if method == rpc::EDIT_MESSAGE {
        sql.execute_batch(
            "CREATE TRIGGER block_primary BEFORE INSERT ON message_repairs_v1
             BEGIN SELECT RAISE(ABORT,'blocked'); END;
             CREATE TRIGGER block_retry BEFORE INSERT ON message_retry_v1
             BEGIN SELECT RAISE(ABORT,'blocked'); END;",
        )
        .unwrap();
        if block_hide {
            sql.execute_batch(
                "CREATE TRIGGER block_hide BEFORE INSERT ON conversation_quarantine
                 BEGIN SELECT RAISE(ABORT,'blocked'); END;",
            )
            .unwrap();
        }
    }
    c.connect().await.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(chat.local_message(5).await.unwrap().messages[0].is_some());
    let mut request = Box::pin(async {
        match method.as_str() {
            rpc::EDIT_MESSAGE => {
                let _ = c
                    .messages()
                    .edit_message(p::EditMessageRequest {
                        target: body(&method, 1).target,
                        message_id: 5,
                        message: Some("edited".into()),
                        ..Default::default()
                    })
                    .await;
            }
            rpc::SEND_REACTION => {
                let choice = RecentReaction::Plain {
                    emoticon: "⭐".into(),
                };
                let _ = chat.replace_reactions(5, vec![choice], false, true).await;
            }
            rpc::SEND_VOTE => {
                let poll = chat.local_poll(5).await.unwrap().poll.unwrap();
                let _ = chat
                    .vote_poll(5, vec![poll.options[1].handle.clone()])
                    .await;
            }
            rpc::CLOSE_POLL => {
                let _ = chat.close_poll(5).await;
            }
            _ => unreachable!(),
        }
    });
    tokio::select! {
        _ = &mut request => panic!("command returned before crash gate"),
        _ = async {
            loop {
                sleep(Duration::from_millis(5)).await;
                if method == rpc::EDIT_MESSAGE {
                    let state = if block_hide { "message_negative_v1 WHERE hidden=0" }
                        else { "message_negative_v1 WHERE hidden=1" };
                    if count(&sql, state) == 2 {
                        assert_eq!(count(&sql, "message_retry_v1"), 0);
                        assert_eq!(count(&sql, "message_repairs_v1"), 0);
                        break;
                    }
                } else if count(&sql, "engagement_dispatch_v1") == 1
                    && count(&sql, "engagement_refresh_v1") == 0 {
                    break;
                }
            }
        } => std::process::exit(EXIT),
    }
}

async fn host(
    listener: &TcpListener,
    calls: mpsc::Sender<RpcRequest>,
    method: &'static str,
    hold: Arc<tokio::sync::Notify>,
) -> syntra_net::tcp::HostHandle {
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
        let calls = calls.clone();
        let hold = hold.clone();
        async move {
            let name = r.method.clone();
            if name != GET_SESSIONS {
                calls.send(r).await.unwrap();
            }
            let payload = match name.as_str() {
                rpc::SEND_REACTION | rpc::SEND_VOTE | rpc::CLOSE_POLL => {
                    hold.notified().await;
                    vec![]
                }
                rpc::EDIT_MESSAGE => p::EditMessageResponse {
                    updates: [
                        Change::ConversationAccessChanged(p::ConversationAccessChanged {
                            target: Some(parse_target_key("target:room:8").unwrap()),
                        }),
                        Change::MessagesRemoved(p::MessagesRemoved {
                            target: body(method, 1).target,
                            removals: vec![p::MessageRemoval {
                                message_id: 5,
                                scope: 1,
                                message_revision: None,
                            }],
                        }),
                    ]
                    .map(|change| p::Update {
                        change: Some(change),
                    })
                    .into(),
                    ..Default::default()
                }
                .encode_to_vec(),
                rpc::GET_MESSAGES => p::GetMessagesResponse {
                    messages: vec![body(method, 2)],
                    ..Default::default()
                }
                .encode_to_vec(),
                rpc::GET_POLL_RESULTS => p::GetPollResultsResponse {
                    message: Some(body(method, 2)),
                    ..Default::default()
                }
                .encode_to_vec(),
                rpc::GET_HISTORY => p::GetHistoryResponse {
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec(),
                rpc::LIST_MESSAGE_CHANGES => p::ListMessageChangesResponse {
                    last_accept_seq: 17,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec(),
                _ => vec![],
            };
            Frame {
                version: 1,
                request_id: 1,
                body: Some(frame::Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(payload)),
                })),
            }
        }
    })
    .await
    .unwrap()
}

async fn probe(method: &'static str, block_hide: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut calls) = mpsc::channel(32);
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    if block_hide {
        command.env("TINKLE_BLOCK_HIDE", "1");
    }
    let mut child = command
        .args([
            "--ignored",
            "--exact",
            "client::cloud::updates::messages::process_death::exit_child",
        ])
        .env(CHILD, &path)
        .env("TINKLE_MESSAGE_EXIT_METHOD", method)
        .env("TINKLE_MESSAGE_EXIT_PORT", port.to_string())
        .env(
            "TINKLE_MESSAGE_EXIT_PUBLIC_PIN",
            serde_json::to_string(&support::trust().server_public_key).unwrap(),
        )
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let hold = Arc::new(tokio::sync::Notify::new());
    let first = host(&listener, tx.clone(), method, hold.clone()).await;
    let dispatched = calls.recv().await.unwrap();
    assert_eq!(dispatched.method, method);
    let sql = Connection::open(&path).unwrap();
    let reacting = method == rpc::SEND_REACTION;
    if method != rpc::EDIT_MESSAGE {
        // Spend every ordinary reservation while the actual reply is still held.
        assert_eq!(count(&sql, "engagement_dispatch_v1"), 1);
        assert_eq!(
            sql.execute("DELETE FROM engagement_refresh_v1", [])
                .unwrap(),
            if reacting { 2 } else { 1 }
        );
    }
    let status = timeout(PAGE_TIME, child.wait()).await.unwrap().unwrap();
    assert_eq!(status.code(), Some(EXIT));
    hold.notify_one();
    first.close().await;
    assert!(calls.is_empty());
    if block_hide {
        // No handle may escape while offline recovery itself cannot quarantine.
        assert_eq!(count(&sql, "messages WHERE principal='user:42'"), 1);
        assert!(Storage::open(path.to_str().unwrap()).is_err());
        assert_eq!(count(&sql, "message_negative_v1 WHERE hidden=0"), 2);
        sql.execute_batch("DROP TRIGGER block_hide").unwrap();
    }
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let c = client(db.clone(), port).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
    assert_eq!(db.cached_message_ids("user:43", ROOM).unwrap(), [5]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(17));
    if method == rpc::EDIT_MESSAGE {
        assert!(chat.local_message(5).await.unwrap().messages[0].is_none());
        assert!(!db.stream_state(OWNER, ROOM).unwrap().valid);
        assert!(!db.stream_state(OWNER, "target:room:8").unwrap().valid);
        assert!(!c.is_connected().await);
        sql.execute_batch("DROP TRIGGER block_primary; DROP TRIGGER block_retry;")
            .unwrap();
        let pass = Pass {
            principal: OWNER.into(),
            incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
            id: 99,
        };
        pass.begin(&db).unwrap();
        pass.claim_message_repairs(&db, &deployment, "").unwrap();
        assert_eq!(count(&sql, "message_negative_v1"), 0);
        assert_eq!(count(&sql, "message_tombstones WHERE message_id=5"), 1);
        assert_eq!(count(&sql, "message_repairs_v1"), 2);
    } else {
        assert_eq!(count(&sql, "engagement_dispatch_v1"), 0);
        assert_eq!(
            count(&sql, "engagement_refresh_v1"),
            if reacting { 2 } else { 1 }
        );
        assert!(c.local_recent_reactions().await.unwrap().choices.is_none());
        let (result, second) = tokio::join!(c.connect(), host(&listener, tx, method, hold));
        result.unwrap();
        c.start(vec![]).await.unwrap();
        let start = Instant::now();
        while count(&sql, "engagement_refresh_v1") != 0
            || db.message_repairs_pending(OWNER, &deployment).unwrap()
        {
            assert!(
                start.elapsed() < PAGE_TIME,
                "repair did not drain: {method}"
            );
            sleep(Duration::from_millis(10)).await;
        }
        if reacting {
            let summary = chat.local_reactions(5).await.unwrap();
            assert!(summary.results.unwrap().is_empty());
            let recent = c.local_recent_reactions().await.unwrap();
            assert!(recent.choices.unwrap().is_empty());
            let frozen: Vec<u8> = sql
                .query_row("SELECT body FROM community_intent_v1", [], |r| r.get(0))
                .unwrap();
            assert!(frozen == dispatched.payload);
        } else {
            let poll = chat.local_poll(5).await.unwrap().poll.unwrap();
            assert_eq!(poll.closed, method == rpc::CLOSE_POLL);
            assert_eq!(poll.options[1].chosen, Some(method == rpc::SEND_VOTE));
            assert_eq!(count(&sql, "community_intent_v1"), 0);
        }
        c.close().await;
        second.close().await;
        let mut exact = 0;
        let mut recent = 0;
        while let Ok(r) = calls.try_recv() {
            match r.method.as_str() {
                rpc::GET_MESSAGES if reacting => {
                    let req = p::GetMessagesRequest::decode(&*r.payload).unwrap();
                    assert_eq!(
                        (req.target, req.message_ids),
                        (body(method, 1).target, vec![5])
                    );
                    exact += 1;
                }
                rpc::GET_POLL_RESULTS if !reacting => {
                    let req = p::GetPollResultsRequest::decode(&*r.payload).unwrap();
                    assert_eq!((req.target, req.message_id), (body(method, 1).target, 5));
                    exact += 1;
                }
                rpc::GET_RECENT_REACTIONS => recent += 1,
                rpc::GET_HISTORY
                | rpc::LIST_MESSAGE_CHANGES
                | rpc::LIST_MESSAGE_REACTIONS
                | rpc::BATCH_GET_MESSAGE_REACTIONS => {}
                _ => panic!("unexpected dispatch during repair"),
            }
        }
        assert_eq!((exact, recent), (1, i32::from(reacting)));
    }
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(17));
    assert_eq!(
        count(&sql, "recipient_updates_v1 WHERE checkpoint=X'55'"),
        1
    );
}

#[tokio::test]
async fn both_negative_queues_fail_before_exit() {
    for block_hide in [false, true] {
        timeout(
            Duration::from_secs(15),
            probe(rpc::EDIT_MESSAGE, block_hide),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn lost_reservations_recover_only_reads_after_exit() {
    for method in [rpc::SEND_REACTION, rpc::SEND_VOTE, rpc::CLOSE_POLL] {
        timeout(Duration::from_secs(15), probe(method, false))
            .await
            .unwrap();
    }
}
