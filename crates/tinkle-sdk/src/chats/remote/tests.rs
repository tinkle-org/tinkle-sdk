use super::*;
#[path = "../activity/send_tests.rs"]
mod activity;
#[path = "../analytics/peer.rs"]
mod analytics_peer;
#[cfg(tinkle_async_actions)]
#[path = "../attachment_tests.rs"]
mod attachments;
#[path = "../mutations/channel_tests.rs"]
mod channel_history;
#[path = "../mutations/tests.rs"]
mod mutations;
use crate::{
    chats::snapshots::canonical, session_review_tests::support, ChatId, Client, Enrollment,
    ErrorCode, Storage, TrustSource,
};
use std::{future::Future, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods;
use tinkle_sdk_storage::{CacheOps, DialogRow, OutgoingJob, OutgoingState};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const OWNER: &str = "user:42";
const KEY: &str = "target:user:7";
const WAIT: Duration = Duration::from_secs(5);

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

fn source() -> TrustSource {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    }
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connect(db: Arc<Storage>) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    connect_with_store(db, None).await
}

async fn connect_with_store(
    db: Arc<Storage>,
    expires: Option<i64>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let config = support::config(listener.local_addr().unwrap());
    let client = Client::new_sqlite(config, source(), db);
    let (tx, calls) = mpsc::channel(2);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        _ => {
                            let (reply, result) = oneshot::channel();
                            tx.send((req, reply)).await.unwrap();
                            result.await.unwrap_or(Outcome::Payload(vec![]))
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    client.set_principal_user_id(42).await;
    if let Some(expires) = expires {
        let (store, status) =
            crate::enrollment::review_tests::fixture_store(&client, expires).await;
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client
            .retirement
            .bind(support::trust(), &status, store, false, true);
        client.arm_retirement_schedule().await;
    }
    client.connect().await.unwrap();
    (client, server.await.unwrap(), calls)
}

async fn held<T, E: std::fmt::Debug>(
    calls: &mut Calls,
    work: &mut (impl Future<Output = Result<T, E>> + Unpin),
    method: &str,
    request: impl Message,
) -> oneshot::Sender<Outcome> {
    let (req, reply) = tokio::select! {
        result = work => panic!("premature completion: {:?}", result.err()),
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
    };
    assert_eq!(req.method, method);
    assert_eq!(req.payload, request.encode_to_vec());
    reply
}

fn body(id: i64, seq: i64) -> p::Message {
    p::Message {
        target: Some(canonical(KEY).unwrap()),
        message_id: id,
        accept_seq: Some(seq),
        body_revision: Some(2),
        from_id: 7,
        message: format!("body {seq}"),
        ..Default::default()
    }
}

fn dialogs(cursor: Option<&str>) -> p::GetDialogsRequest {
    p::GetDialogsRequest {
        limit: Some(2),
        cursor: cursor.map(str::to_owned),
        ..Default::default()
    }
}

fn history(offset_id: Option<i64>) -> p::GetHistoryRequest {
    p::GetHistoryRequest {
        target: Some(canonical(KEY).unwrap()),
        limit: 2,
        offset_id,
        ..Default::default()
    }
}

fn lookup(ids: &[i64]) -> p::GetMessagesRequest {
    p::GetMessagesRequest {
        target: Some(canonical(KEY).unwrap()),
        message_ids: ids.to_vec(),
    }
}

fn reply(tx: oneshot::Sender<Outcome>, page: impl Message) {
    tx.send(Outcome::Payload(page.encode_to_vec())).unwrap();
}

#[tokio::test]
async fn scoped_rejections_withdraw_only_disclosed_users_before_local_reads() {
    use crate::{thread_messages::ThreadReadError, LocalUser};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecars.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (c, host, mut calls) = connect_with_store(db.clone(), Some(4_102_444_800)).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(1).unwrap();
    let user = |id| p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id,
            name: Some("disclosed".into()),
            ..Default::default()
        })),
    };
    // A foreign thread, a tombstoned reply, and a lookup exceeding the body decoder budget.
    for root in [Some(99), Some(1), None] {
        let mut seed = Box::pin(c.load_dialogs_network_only(dialogs(None)));
        reply(
            held(&mut calls, &mut seed, rpc::GET_DIALOGS, dialogs(None)).await,
            p::GetDialogsResponse {
                users: vec![user(7), user(8)],
                ..Default::default()
            },
        );
        timeout(WAIT, seed).await.unwrap().unwrap();
        let slots = c.local_users(42, vec![7, 8]).await.unwrap();
        assert!(slots.iter().all(|s| matches!(s, LocalUser::Visible { .. })));
        if let Some(root) = root {
            if root == 1 {
                db.apply_journal_page_fenced(
                    OWNER,
                    KEY,
                    &CacheOps {
                        remove_messages: vec![(KEY.into(), 2)],
                        ..Default::default()
                    },
                    1,
                    0,
                )
                .unwrap();
            }
            let mut read = Box::pin(thread.load_messages(None, 10));
            let request = p::ListThreadMessagesRequest {
                target: Some(canonical(KEY).unwrap()),
                message_id: 1,
                limit: 10,
                ..Default::default()
            };
            let mut message = body(2, 2);
            message.reply_to = Some(p::MessageReplyHeader {
                thread_root_id: root,
                reply_to_message_id: root,
                ..Default::default()
            });
            reply(
                held(&mut calls, &mut read, rpc::LIST_THREAD_MESSAGES, request).await,
                p::ListThreadMessagesResponse {
                    messages: vec![message],
                    users: vec![user(7)],
                    count: 1,
                    ..Default::default()
                },
            );
            let result = timeout(WAIT, read).await.unwrap();
            if root == 1 {
                assert!(matches!(result, Err(ThreadReadError::ScopeChanged)));
            } else {
                assert!(matches!(result, Err(ThreadReadError::InvalidResponse)));
            }
        } else {
            // Sidecar withdrawal precedes the stricter 200-user body decoder budget.
            let mut read = Box::pin(chat.lookup_messages(vec![2]));
            reply(
                held(&mut calls, &mut read, rpc::GET_MESSAGES, lookup(&[2])).await,
                p::GetMessagesResponse {
                    users: std::iter::once(7)
                        .chain(1000..1200)
                        .map(|id| p::User {
                            user_type: Some(p::user::UserType::Empty(p::user::Empty { id })),
                        })
                        .collect(),
                    ..Default::default()
                },
            );
            assert!(matches!(
                timeout(WAIT, read).await.unwrap(),
                Err(TinkleError::Codec(_))
            ));
        }
        let slots = c.local_users(42, vec![7, 8]).await.unwrap();
        if root.is_some() {
            assert!(matches!(slots[0], LocalUser::Unknown { user_id: 7 }));
        } else {
            assert!(matches!(slots[0], LocalUser::Unavailable { user_id: 7 }));
        }
        assert!(matches!(slots[1], LocalUser::Visible { .. }));
        let local = thread.local_messages(None, 10).await.unwrap();
        assert!(local.replies.is_empty());
        assert!(calls.is_empty());
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn list_follows_filtered_pages_and_projects_committed_heads() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let mut load = Box::pin(c.load_chats(42, None, 2));
    reply(
        held(&mut calls, &mut load, rpc::GET_DIALOGS, dialogs(None)).await,
        p::GetDialogsResponse {
            next_cursor: Some("opaque".into()),
            ..Default::default()
        },
    );
    let head = p::Dialog {
        target: Some(canonical(KEY).unwrap()),
        top_message: i64::MAX,
        unread_count: 3,
        read_outbox_max_id: Some(0),
        unread_mention_count: Some(0),
        draft: Some(p::DraftMessage {
            message: "plain".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut preview = body(i64::MAX, 8);
    preview.media = Some(p::Media {
        media: Some(p::media::Media::Photo(p::Photo {
            file_id: 17,
            ..Default::default()
        })),
    });
    reply(
        held(
            &mut calls,
            &mut load,
            rpc::GET_DIALOGS,
            dialogs(Some("opaque")),
        )
        .await,
        p::GetDialogsResponse {
            dialogs: vec![head.clone()],
            messages: vec![preview],
            next_cursor: Some("next".into()),
            ..Default::default()
        },
    );
    let first = timeout(WAIT, load).await.unwrap().unwrap();
    let item = &first.snapshot.chats[0];
    assert_eq!(item.preview.as_ref().unwrap().file_id, Some(17));
    assert_eq!(item.unread_count, 3);
    assert_eq!(item.unread_mention_count, Some(0));
    assert_eq!(item.unread_reaction_count, None);
    assert_eq!(item.read_outbox_max_id, Some(0));
    assert_eq!(first.drafts[0].as_deref(), Some("plain"));
    assert_eq!(
        first.snapshot.revision,
        c.local_chats(2).await.unwrap().revision
    );
    let mut older = Box::pin(c.load_chats(42, first.older, 2));
    reply(
        held(
            &mut calls,
            &mut older,
            rpc::GET_DIALOGS,
            dialogs(Some("next")),
        )
        .await,
        p::GetDialogsResponse {
            dialogs: vec![
                head,
                p::Dialog {
                    target: Some(canonical("target:room:7").unwrap()),
                    top_message: 21,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    );
    let last = timeout(WAIT, older).await.unwrap().unwrap();
    assert!(last.older.is_none());
    assert_eq!(last.snapshot.chats.len(), 1);
    assert_eq!(last.snapshot.chats[0].target_key, "target:room:7");
    assert!(last.snapshot.chats[0].preview.is_none());
    assert!(last.drafts.is_empty());
    // A new scan with a head but no disclosed body must not replay the previous preview.
    let mut refresh = Box::pin(c.load_chats(42, None, 2));
    reply(
        held(&mut calls, &mut refresh, rpc::GET_DIALOGS, dialogs(None)).await,
        p::GetDialogsResponse {
            dialogs: vec![p::Dialog {
                target: Some(canonical(KEY).unwrap()),
                top_message: i64::MAX,
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    let refreshed = timeout(WAIT, refresh).await.unwrap().unwrap();
    assert!(refreshed.snapshot.chats[0].preview.is_none());
    assert!(calls.is_empty());
    assert!(c.tracked_targets().await.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn history_and_lookup_use_visible_winners_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    db.apply_journal_page_fenced(
        OWNER,
        KEY,
        &CacheOps {
            remove_messages: vec![(KEY.into(), 8)],
            ..Default::default()
        },
        33,
        0,
    )
    .unwrap();
    db.insert_outgoing(
        OWNER,
        &OutgoingJob {
            job_id: "draft-job".into(),
            source: support::trust().outbox_namespace(),
            target_key: KEY.into(),
            method: rpc::SEND_MEDIA.into(),
            payload: vec![0xff],
            state: OutgoingState::Prepared,
            revision: 0,
            response: vec![],
            last_outcome: None,
            cache_generation: 0,
            cache_incarnation: 0,
        },
    )
    .unwrap();
    let mut load = Box::pin(chat.load_messages(None, 2));
    reply(
        held(&mut calls, &mut load, rpc::GET_HISTORY, history(None)).await,
        p::GetHistoryResponse {
            messages: vec![body(2, 10), body(i64::MAX, 9)],
            count: 99,
            ..Default::default()
        },
    );
    let page = timeout(WAIT, load).await.unwrap().unwrap();
    assert_eq!(page.snapshot.messages[0].message_id, i64::MAX);
    assert_eq!(page.snapshot.messages[1].accept_seq, 10);
    assert_eq!(page.snapshot.outbox[0].operation_id, "draft-job");
    assert_eq!(page.more_available, None);
    assert_eq!(page.total_count, 99);
    assert!(c
        .chat(ChatId::Room(7))
        .unwrap()
        .load_messages(page.older.clone(), 2)
        .await
        .is_err());
    let mut older = Box::pin(chat.load_messages(page.older, 2));
    reply(
        held(
            &mut calls,
            &mut older,
            rpc::GET_HISTORY,
            history(Some(i64::MAX)),
        )
        .await,
        p::GetHistoryResponse {
            messages: vec![body(9, 5), body(8, 4)],
            more_available: Some(false),
            ..Default::default()
        },
    );
    let last = timeout(WAIT, older).await.unwrap().unwrap();
    assert!(last.older.is_none());
    assert_eq!(last.snapshot.messages.len(), 1);
    assert_eq!(last.snapshot.messages[0].message_id, 9);
    let ids = [9, 2, 8, i64::MAX];
    let mut exact = Box::pin(chat.lookup_messages(ids.to_vec()));
    let mut stale = body(9, 5);
    stale.body_revision = Some(1);
    stale.message = "stale".into();
    reply(
        held(&mut calls, &mut exact, rpc::GET_MESSAGES, lookup(&ids)).await,
        p::GetMessagesResponse {
            messages: vec![body(i64::MAX, 9), body(8, 4), stale],
            ..Default::default()
        },
    );
    let result = timeout(WAIT, exact).await.unwrap().unwrap();
    assert_eq!(result.missing_ids, [2, 8]);
    assert_eq!(result.snapshot.messages[0].text, "body 5");
    assert_eq!(result.snapshot.messages[1].message_id, i64::MAX);
    assert_eq!(
        result.snapshot.revision,
        chat.local_messages(3).await.unwrap().revision
    );
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(33));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
    drop((chat, c, db));
    assert_eq!(
        open().cached_message_ids(OWNER, KEY).unwrap(),
        [2, 9, i64::MAX]
    );
}

#[tokio::test]
async fn dm_sender_is_checked_before_hydration_and_on_cached_winners() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let unrelated = p::Message {
        from_id: 8,
        body_revision: Some(3),
        ..body(1, 1)
    };
    let fresh = p::Message {
        from_id: 42,
        body_revision: Some(4),
        ..body(1, 1)
    };
    for (incoming, cached, valid) in [
        (unrelated.clone(), false, false),
        (body(1, 1), true, false),
        (fresh, false, true),
    ] {
        if cached {
            let ops = project::project_message_to_ops(KEY, &unrelated).unwrap();
            db.apply_journal_page_fenced(OWNER, KEY, &ops, 1, 0)
                .unwrap();
        }
        let mut load = Box::pin(c.load_history_page(history(None)));
        reply(
            held(&mut calls, &mut load, rpc::GET_HISTORY, history(None)).await,
            p::GetHistoryResponse {
                messages: vec![incoming.clone()],
                more_available: Some(false),
                ..Default::default()
            },
        );
        let history = load.await;
        let mut list = Box::pin(c.load_dialogs(dialogs(None)));
        reply(
            held(&mut calls, &mut list, rpc::GET_DIALOGS, dialogs(None)).await,
            p::GetDialogsResponse {
                dialogs: vec![p::Dialog {
                    target: incoming.target,
                    top_message: 1,
                    ..Default::default()
                }],
                messages: vec![incoming.clone()],
                ..Default::default()
            },
        );
        let list = list.await;
        if valid {
            assert_eq!(history.unwrap().messages, std::slice::from_ref(&incoming));
            assert_eq!(list.unwrap().messages, [incoming]);
        } else {
            assert!(matches!(history, Err(TinkleError::Codec(_))));
            assert!(matches!(list, Err(TinkleError::Codec(_))));
            assert_eq!(
                db.cached_message_ids(OWNER, KEY).unwrap().is_empty(),
                !cached
            );
        }
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn dm_sender_is_checked_on_server_search_pages() {
    let (c, host, mut calls) = connect(Arc::new(Storage::open_in_memory().unwrap())).await;
    let api = c.messages();
    let req = p::SearchRequest {
        limit: 1,
        ..Default::default()
    };
    for from_id in [8, 7, 42] {
        let mut search = Box::pin(api.search(req.clone()));
        reply(
            held(&mut calls, &mut search, rpc::SEARCH, req.clone()).await,
            p::SearchResponse {
                messages: vec![p::Message {
                    from_id,
                    ..body(1, 1)
                }],
                ..Default::default()
            },
        );
        assert_eq!(search.await.is_ok(), from_id != 8);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn invalid_requests_and_malformed_pages_do_not_hydrate() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    assert!(c.load_chats(43, None, 2).await.is_err());
    assert!(chat.load_messages(None, 101).await.is_err());
    for ids in [vec![], vec![1, 0], vec![1, 1], (1..=101).collect()] {
        assert!(chat.lookup_messages(ids).await.is_err());
    }
    assert!(calls.is_empty());
    let mut list = Box::pin(c.load_chats(42, None, 2));
    for token in [None, Some("a"), Some("b")] {
        reply(
            held(&mut calls, &mut list, rpc::GET_DIALOGS, dialogs(token)).await,
            p::GetDialogsResponse {
                next_cursor: Some(if token == Some("a") { "b" } else { "a" }.into()),
                ..Default::default()
            },
        );
    }
    assert!(matches!(list.await, Err(TinkleError::Codec(_))));
    let mut load = Box::pin(chat.load_messages(None, 2));
    let mut foreign = body(4, 7);
    foreign.target = Some(canonical("target:room:7").unwrap());
    reply(
        held(&mut calls, &mut load, rpc::GET_HISTORY, history(None)).await,
        p::GetHistoryResponse {
            messages: vec![body(9, 5), foreign],
            ..Default::default()
        },
    );
    assert!(matches!(load.await, Err(TinkleError::Codec(_))));
    for messages in [vec![body(9, 5), body(9, 5)], vec![body(7, 5)]] {
        let mut exact = Box::pin(chat.lookup_messages(vec![9, 10]));
        reply(
            held(&mut calls, &mut exact, rpc::GET_MESSAGES, lookup(&[9, 10])).await,
            p::GetMessagesResponse {
                messages,
                ..Default::default()
            },
        );
        assert!(matches!(exact.await, Err(TinkleError::Codec(_))));
    }
    assert!(db.cached_message_ids(OWNER, KEY).unwrap().is_empty());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn removal_after_selection_fences_publication() {
    use crate::chats::snapshots::tests::HOLD;
    use tokio::sync::Notify;

    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut load = Box::pin(HOLD.scope(gates.clone(), chat.load_messages(None, 2)));
    reply(
        held(&mut calls, &mut load, rpc::GET_HISTORY, history(None)).await,
        p::GetHistoryResponse {
            messages: vec![body(9, 5)],
            ..Default::default()
        },
    );
    let remove = async {
        gates.0.notified().await;
        db.apply_journal_page_fenced(
            OWNER,
            KEY,
            &CacheOps {
                remove_messages: vec![(KEY.into(), 9)],
                ..Default::default()
            },
            30,
            0,
        )
        .unwrap();
        gates.1.notify_one();
    };
    let (result, ()) = timeout(WAIT, async { tokio::join!(load, remove) })
        .await
        .unwrap();
    assert!(matches!(result, Err(TinkleError::Sync(_))));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn continuation_budgets_and_cycles_are_fenced_before_commit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let mut list = Box::pin(c.load_chats(42, None, 2));
    let mut cursor = None;
    for index in 1..=10 {
        let request = dialogs(cursor.as_deref());
        cursor = Some(index.to_string());
        reply(
            held(&mut calls, &mut list, rpc::GET_DIALOGS, request).await,
            p::GetDialogsResponse {
                next_cursor: cursor.clone(),
                ..Default::default()
            },
        );
    }
    let first = timeout(WAIT, list).await.unwrap().unwrap();
    assert!(first.snapshot.chats.is_empty());
    let mut next = Box::pin(c.load_chats(42, first.older, 2));
    let request = dialogs(Some("10"));
    reply(
        held(&mut calls, &mut next, rpc::GET_DIALOGS, request).await,
        p::GetDialogsResponse {
            next_cursor: Some("1".into()),
            ..Default::default()
        },
    );
    assert!(matches!(next.await, Err(TinkleError::Codec(_))));

    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut before = None;
    for (offset, next) in [(None, 71), (Some(71), 72), (Some(72), 71)] {
        let mut page = Box::pin(chat.load_messages(before.take(), 2));
        reply(
            held(&mut calls, &mut page, rpc::GET_HISTORY, history(offset)).await,
            p::GetHistoryResponse {
                messages: vec![body(next, next)],
                more_available: Some(true),
                offset_id_offset: Some(next),
                ..Default::default()
            },
        );
        let result = timeout(WAIT, page).await.unwrap();
        if offset == Some(72) {
            assert!(matches!(result, Err(TinkleError::Codec(_))));
        } else {
            before = result.unwrap().older;
        }
    }
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn denial_stops_pending_reads_without_echoing_peer_text() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect_with_store(db, Some(1)).await;
    // Finish InitConnect before holding history open, even if session review hasn't run.
    timeout(WAIT, c.account().get_sessions())
        .await
        .unwrap()
        .unwrap();
    let gate = c.connect_lock.lock().await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut load = Box::pin(chat.load_messages(None, 2));
    let late = held(&mut calls, &mut load, rpc::GET_HISTORY, history(None)).await;
    let mut exact = Box::pin(chat.lookup_messages(vec![9]));
    held(&mut calls, &mut exact, rpc::GET_MESSAGES, lookup(&[9]))
        .await
        .send(Outcome::Error(RpcError {
            code: ErrorCode::PermissionDenied as i32,
            message: "untrusted detail".into(),
        }))
        .unwrap();
    let error = timeout(WAIT, exact).await.unwrap().err().unwrap();
    assert!(c.retirement.has_pending_loss());
    assert_eq!(error.code(), ErrorCode::PermissionDenied);
    assert!(
        matches!(error, TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. })
        if message == "chat read rejected")
    );
    assert!(timeout(WAIT, load).await.unwrap().is_err());
    drop(late);
    assert!(c.load_chats(42, None, 2).await.is_err());
    assert!(calls.is_empty());
    drop(gate);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn late_replies_cannot_cross_aba_replacement_wipe_or_cancellation() {
    for action in ["aba", "replacement", "late denial", "wipe", "cancel"] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let mut load = Box::pin(chat.lookup_messages(vec![9]));
        let late = held(&mut calls, &mut load, rpc::GET_MESSAGES, lookup(&[9])).await;
        match action {
            "aba" => {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
            "replacement" | "late denial" => c.replace_trust_source(source()).await.unwrap(),
            "wipe" => db.clear_principal(OWNER).unwrap(),
            _ => {}
        }
        let payload = Outcome::Payload(
            p::GetMessagesResponse {
                messages: vec![body(9, 5)],
                ..Default::default()
            }
            .encode_to_vec(),
        );
        if action == "late denial" {
            let _ = late.send(Outcome::Error(RpcError {
                code: ErrorCode::PermissionDenied as i32,
                message: "obsolete".into(),
            }));
            let error = timeout(WAIT, load).await.unwrap().err().unwrap();
            assert!(!matches!(error, TinkleError::Syntra(_)));
        } else if action == "cancel" {
            drop(load);
            let _ = late.send(payload);
        } else {
            let _ = late.send(payload);
            assert!(timeout(WAIT, load).await.unwrap().is_err());
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
        assert!(db.cached_message_ids(OWNER, KEY).unwrap().is_empty());
    }
}

#[tokio::test]
async fn terminal_conversation_item_is_local_and_independent_of_private_history() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut item = body(1, 1);
    item.message.clear();
    item.call_summary = Some(p::CallMessageSummary {
        call: Some(p::CallReference {
            kind: Some(p::call_reference::Kind::CallId(17)),
        }),
        media_kind: 2,
        ended: Some(p::CallEnded {
            reason: 1,
            ended_at: Some(prost_types::Timestamp {
                seconds: 123,
                nanos: 0,
            }),
            duration_seconds: Some(0),
        }),
    });
    let seed = project::project_messages_to_ops(KEY, &[item.clone()], &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, KEY, &seed, 33, 0)
        .unwrap();
    let scope = db
        .call_list_scope(OWNER, "deployment", "digest", 0)
        .unwrap();
    scope.remove(&db, &[(false, 17)], || true).unwrap();
    let summary = chat.local_call_summary(1).await.unwrap().unwrap();
    assert!(summary.video && !summary.group);
    assert_eq!(
        (summary.outcome.as_str(), summary.duration_seconds),
        ("completed", Some(0))
    );
    assert_eq!(chat.local_messages(10).await.unwrap().messages.len(), 1);
    item.message = "not a summary".into();
    assert!(crate::chats::engagement::terminal_summary(&item, 0).is_none());
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn foreground_history_withdraws_hidden_bodies_and_files_before_publication() {
    use tinkle_sdk_storage::cloud::{Pass, Progress};

    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let photo = |id| p::Message {
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: id + 100,
                ..Default::default()
            })),
        }),
        ..body(id, id)
    };
    let seed =
        project::project_messages_to_ops(KEY, &[photo(1), photo(2)], &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, KEY, &seed, 33, 0)
        .unwrap();
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = revisions.next().await.unwrap().unwrap();
    assert_eq!(chat.local_messages(10).await.unwrap().messages.len(), 2);
    let pass = Pass {
        principal: OWNER.into(),
        incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
        id: 1,
    };
    pass.begin(&db).unwrap();
    pass.discover(&db, &[KEY.into()], 0).unwrap();
    let next = || pass.next(&db, 0).unwrap().unwrap();
    pass.advance(&db, &next(), Progress::Complete, None, 0, None)
        .unwrap();
    let work = next().with_repair_scope(c.recipient_deployment().await.unwrap());
    let worker = c.for_session_generation(c.session_generation().unwrap());
    let mut load = Box::pin(worker.cloud_history(&pass, &work, 0));
    let request = p::GetHistoryRequest {
        limit: 100,
        ..history(None)
    };
    let mut ttl = photo(1);
    ttl.body_revision = Some(3);
    ttl.ttl_period = 60;
    let mut pending = photo(2);
    pending.scheduled_state = p::MessageScheduledState::Pending as i32;
    let mut unknown = photo(3);
    unknown.scheduled_state = 100;
    let mut unordered = photo(4);
    unordered.accept_seq = None;
    unordered.body_revision = None;
    reply(
        held(&mut calls, &mut load, rpc::GET_HISTORY, request).await,
        p::GetHistoryResponse {
            messages: vec![photo(5), unordered, unknown, pending, ttl],
            more_available: Some(false),
            ..Default::default()
        },
    );
    timeout(WAIT, load).await.unwrap().unwrap();
    let changed = timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(changed.revision > initial.revision);
    let snapshot = chat.local_messages(10).await.unwrap();
    assert_eq!(snapshot.revision, changed.revision);
    assert_eq!(snapshot.messages.len(), 1);
    assert_eq!(snapshot.messages[0].file_id, Some(105));
    let typed = chat.local_message_page(None, 10).await.unwrap();
    assert_eq!(typed.messages.len(), 1);
    assert_eq!(typed.messages[0].file_id, Some(105));
    assert_ne!(typed.coverage, crate::chats::LocalCoverage::Complete);
    let lookup = chat.local_messages_by_id(vec![1, 2, 3, 4]).await.unwrap();
    assert!(lookup.messages.iter().all(Option::is_none));
    for id in 1..=4 {
        assert!(db.list_message_files(OWNER, KEY, id).unwrap().is_empty());
    }
    assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap().len(), 1);
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(33));
    assert!(calls.is_empty());
    c.close().await;
    drop(host);
}

#[tokio::test]
async fn hidden_updates_evict_older_bodies_across_all_readers() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut media = body(9, 5);
    media.media = Some(p::Media {
        media: Some(p::media::Media::Photo(p::Photo {
            file_id: 17,
            ..Default::default()
        })),
    });
    let seed = project::project_message_to_ops(KEY, &media).unwrap();
    db.apply_journal_page_fenced(OWNER, KEY, &seed, 33, 0)
        .unwrap();
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = revisions.next().await.unwrap().unwrap();
    assert_eq!(chat.local_messages(10).await.unwrap().messages.len(), 1);
    let mut hidden = media.clone();
    hidden.ttl_period = 1;
    hidden.body_revision = Some(3);
    let mut load = Box::pin(c.load_chats(42, None, 2));
    reply(
        held(&mut calls, &mut load, rpc::GET_DIALOGS, dialogs(None)).await,
        p::GetDialogsResponse {
            dialogs: vec![p::Dialog {
                target: media.target,
                top_message: 9,
                ..Default::default()
            }],
            messages: vec![hidden],
            ..Default::default()
        },
    );
    let list = timeout(WAIT, load).await.unwrap().unwrap();
    assert!(list.snapshot.chats[0].preview.is_none());
    assert!(db.list_message_files(OWNER, KEY, 9).unwrap().is_empty());
    let changed = timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(changed.revision > initial.revision);
    let snapshot = chat.local_messages(10).await.unwrap();
    assert_eq!(snapshot.revision, changed.revision);
    assert!(snapshot.messages.is_empty());

    let mut pending = body(10, 6);
    pending.scheduled_state = p::MessageScheduledState::Pending as i32;
    pending.accept_seq = None;
    let mut history_load = Box::pin(chat.load_messages(None, 2));
    reply(
        held(
            &mut calls,
            &mut history_load,
            rpc::GET_HISTORY,
            history(None),
        )
        .await,
        p::GetHistoryResponse {
            messages: vec![pending, media], // A fresh request still cannot restore revision 2.
            ..Default::default()
        },
    );
    let page = timeout(WAIT, history_load).await.unwrap().unwrap();
    assert!(page.snapshot.messages.is_empty());
    let mut unknown = body(11, 7);
    unknown.scheduled_state = 100;
    let mut unaccepted = body(12, 8);
    unaccepted.accept_seq = None;
    unaccepted.body_revision = None;
    let mut exact = Box::pin(chat.lookup_messages(vec![11, 12]));
    reply(
        held(&mut calls, &mut exact, rpc::GET_MESSAGES, lookup(&[11, 12])).await,
        p::GetMessagesResponse {
            messages: vec![unknown, unaccepted],
            ..Default::default()
        },
    );
    let result = timeout(WAIT, exact).await.unwrap().unwrap();
    assert_eq!(result.missing_ids, [11, 12]);
    assert!(db.cached_message_ids(OWNER, KEY).unwrap().is_empty());
    assert!(chat.local_messages(10).await.unwrap().messages.is_empty());
    assert!(c.local_chats(2).await.unwrap().chats[0].preview.is_none());
    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(33));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn dialog_cursor_limit_counts_bytes_before_following() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, host, mut calls) = connect(db).await;
    let token = "é".repeat(2048);
    let mut list = Box::pin(c.load_chats(42, None, 2));
    for (cursor, next) in [
        (None, token.clone()),
        (Some(token.as_str()), format!("{token}x")),
    ] {
        reply(
            held(&mut calls, &mut list, rpc::GET_DIALOGS, dialogs(cursor)).await,
            p::GetDialogsResponse {
                next_cursor: Some(next),
                ..Default::default()
            },
        );
    }
    assert!(matches!(
        timeout(WAIT, list).await.unwrap(),
        Err(TinkleError::Codec(_))
    ));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}
