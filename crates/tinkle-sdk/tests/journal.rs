//! Returning TCP → target reconciliation → durable SQLite and public chat reads.
#![cfg(not(target_arch = "wasm32"))]

#[path = "support/push_enrollment.rs"]
mod push_enrollment;
#[expect(dead_code, reason = "only Returning connections are accepted")]
mod support;

use prost::Message;
use std::{sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::{self, Secret32},
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{chats::LocalCoverage, ChatId, Client, CloudSyncStatus, Storage, TinkleError};
use tinkle_sdk_schema::{methods, methods::messagesservice as rpc, proto as p};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

const OWNER: &str = "user:42";
const KEY: &str = "target:room:7";
const TARGET: p::Target = p::Target {
    kind: Some(p::target::Kind::ChatId(7)),
};
const WAIT: Duration = Duration::from_secs(10);

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == 1 && ctx.handle == [8; 8] {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

type Reply = oneshot::Sender<Vec<u8>>;
struct Calls(mpsc::Receiver<(RpcRequest, Reply)>);

async fn accept(listener: &TcpListener) -> (HostHandle, Calls) {
    let mut security = support::server_security();
    security.mode = secure_channel::Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let (tx, rx) = mpsc::channel(2);
    let stream = listener.accept().await.unwrap().0;
    let host = support::accept_with_security(stream, security, move |req, _| {
        let tx = tx.clone();
        async move {
            let bytes = match req.method.as_str() {
                methods::accountservice::GET_SESSIONS
                | methods::helpservice::GET_CONFIG
                | methods::helpservice::GET_APP_CONFIG
                | rpc::BATCH_GET_MESSAGE_REACTIONS
                | rpc::LIST_MESSAGE_REACTIONS => vec![],
                methods::stickersservice::GET_OWNED_PACKS => {
                    assert_eq!(
                        req.payload,
                        p::GetOwnedPacksRequest {
                            limit: 50,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    );
                    vec![]
                }
                methods::stickersservice::GET_ARCHIVED_PACKS => {
                    assert_eq!(
                        req.payload,
                        p::GetArchivedPacksRequest {
                            limit: 50,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    );
                    vec![]
                }
                methods::paymentsservice::GET_MY_ENTITLEMENTS
                | methods::botsservice::LIST_OWNED_BOTS
                | methods::boostsservice::GET_BOOST_CONFIGURATION
                | methods::stickersservice::GET_INSTALLED_PACKS
                | methods::stickersservice::GET_RECENT_STICKERS
                | methods::stickersservice::GET_FAVORITE_STICKERS
                | methods::callsservice::LIST_ACTIVE_CALLS => {
                    assert!(req.payload.is_empty());
                    vec![]
                }
                methods::callsservice::LIST_CALL_HISTORY => {
                    let page = p::ListCallHistoryRequest::decode(&*req.payload).unwrap();
                    assert_eq!((page.page_size, page.page_token), (Some(100), None));
                    vec![]
                }
                methods::socialservice::LIST_POSTS => {
                    let page = p::ListPostsRequest::decode(&*req.payload).unwrap();
                    assert!(page.user_id > 0);
                    assert_eq!((page.page_size, page.page_token), (Some(100), None));
                    vec![]
                }
                methods::socialservice::LIST_DAILY_ARCHIVE => {
                    let page = p::ListDailyArchiveRequest::decode(&*req.payload).unwrap();
                    assert_eq!((page.page_size, page.page_token), (Some(100), None));
                    vec![]
                }
                methods::socialservice::LIST_POST_FEED => {
                    let page = p::ListPostFeedRequest::decode(&*req.payload).unwrap();
                    assert_eq!((page.page_size, page.page_token), (Some(100), None));
                    vec![]
                }
                methods::socialservice::LIST_DAILY_FEED => {
                    let page = p::ListDailyFeedRequest::decode(&*req.payload).unwrap();
                    assert_eq!((page.page_size, page.page_token), (Some(100), None));
                    vec![]
                }
                methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                    sequence: p::KeepAliveRequest::decode(&*req.payload).unwrap().sequence,
                }
                .encode_to_vec(),
                _ => {
                    let (reply, wait) = oneshot::channel();
                    tx.send((req, reply)).await.unwrap();
                    wait.await.unwrap_or_default()
                }
            };
            Frame {
                version: 1,
                request_id: 1,
                body: Some(frame::Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(bytes)),
                })),
            }
        }
    })
    .await
    .unwrap();
    (host, Calls(rx))
}

async fn open(path: &str, listener: &TcpListener) -> (Client, HostHandle, Calls) {
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        support::source(),
        Arc::new(Storage::open(path).unwrap()),
    );
    let trust = support::trust();
    let ((), (host, calls)) =
        tokio::join!(push_enrollment::restore(&c, &trust, 42), accept(listener));
    assert!(c.is_connected().await);
    (c, host, calls)
}

impl Calls {
    async fn expect(&mut self, method: &str) -> (Vec<u8>, Reply) {
        let (req, reply) = self.0.recv().await.unwrap();
        assert_eq!(req.method, method);
        (req.payload, reply)
    }

    async fn hold_journal(&mut self, after: i64) -> Reply {
        let (bytes, reply) = self.expect(rpc::LIST_MESSAGE_CHANGES).await;
        let req = p::ListMessageChangesRequest::decode(&*bytes).unwrap();
        assert_eq!(req.target, Some(TARGET));
        assert_eq!((req.after_accept_seq, req.limit), (after, 500));
        reply
    }

    async fn journal(&mut self, after: i64, page: p::ListMessageChangesResponse) {
        let reply = self.hold_journal(after).await;
        reply.send(page.encode_to_vec()).unwrap();
    }

    async fn lookup(&mut self, ids: &[i64]) -> Reply {
        let (bytes, reply) = self.expect(rpc::GET_MESSAGES).await;
        let req = p::GetMessagesRequest::decode(&*bytes).unwrap();
        assert_eq!(req.target, Some(TARGET));
        assert_eq!(req.message_ids, ids);
        reply
    }

    async fn history(&mut self, messages: Vec<p::Message>) {
        let (bytes, reply) = self.expect(rpc::GET_HISTORY).await;
        let req = p::GetHistoryRequest::decode(&*bytes).unwrap();
        assert_eq!(
            (req.target, req.offset_id, req.limit),
            (Some(TARGET), None, 100)
        );
        let response = p::GetHistoryResponse {
            count: messages.len() as i32,
            messages,
            more_available: Some(false),
            ..Default::default()
        };
        reply.send(response.encode_to_vec()).unwrap();
    }
}

fn page(
    changes: Vec<p::TargetChange>,
    last_accept_seq: i64,
    more_available: Option<bool>,
) -> p::ListMessageChangesResponse {
    p::ListMessageChangesResponse {
        changes,
        last_accept_seq,
        more_available,
    }
}

fn body(id: i64, revision: i64) -> p::Message {
    p::Message {
        target: Some(TARGET),
        from_id: 42,
        message_id: id,
        message: format!("photo {id}/{revision}"),
        accept_seq: Some(10 - id),
        body_revision: Some(revision),
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 1000 + id,
                ..Default::default()
            })),
        }),
        ..Default::default()
    }
}

fn marker(accept_seq: i64, message_id: i64, kind: p::TargetChangeKind) -> p::TargetChange {
    p::TargetChange {
        accept_seq,
        message_id,
        kind: kind as i32,
        message_revision: Some(3),
        ..Default::default()
    }
}

fn edit(seq: i64, id: i64) -> p::TargetChange {
    p::TargetChange {
        message: Some(body(id, 4)),
        ..marker(seq, id, p::TargetChangeKind::Edited)
    }
}

#[tokio::test]
async fn filtered_horizons_and_gaps_preserve_local_clocks_not_coverage() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (c, host, mut calls) = open(":memory:", &listener).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
            calls.journal(0, page(vec![], 20, Some(true))).await;
            let changes = vec![edit(24, 9), edit(30, 5)];
            let reply = calls.hold_journal(20).await;
            assert_eq!(c.target_cursor(KEY).await, Some(20));
            reply
                .send(page(changes, 37, Some(true)).encode_to_vec())
                .unwrap();
            // The gap prompts a separate history read, not synthetic journal entries.
            calls.history(vec![body(2, 1)]).await;
            let lookup = calls.lookup(&[9, 5]).await;
            assert_eq!(c.target_cursor(KEY).await, Some(20));
            lookup.send(vec![]).unwrap();
            let reply = calls.hold_journal(37).await;
            assert_eq!(c.target_cursor(KEY).await, Some(37));
            reply
                .send(page(vec![], 41, Some(false)).encode_to_vec())
                .unwrap();
            calls.history(vec![]).await;
        });
        assert_eq!(result.unwrap(), 2);
        let db = c.sqlite_storage().unwrap();
        assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(41));
        assert_eq!(db.load_journal("user:43", KEY).unwrap(), None);
        assert_eq!(db.load_journal(OWNER, "target:user:7").unwrap(), None);
        let local = chat.local_message_page(None, 10).await.unwrap();
        assert_eq!(local.coverage, LocalCoverage::Unknown);
        assert!(local.older.is_none() && local.newer.is_none());
        let clocks: Vec<_> = local
            .messages
            .iter()
            .map(|m| (m.message_id, m.body_revision))
            .collect();
        assert_eq!(clocks, [(9, Some(4)), (5, Some(4)), (2, Some(1))]);
        assert_eq!(local.messages[0].accept_seq, 1);
        c.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn absent_continuation_bounds_repage_and_leaves_foreground_unknown() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (c, host, mut calls) = open(":memory:", &listener).await;
        let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
            calls.journal(0, page(vec![], 12, None)).await;
            calls.journal(12, page(vec![edit(13, 9)], 19, None)).await;
            calls.lookup(&[9]).await.send(vec![]).unwrap();
            calls.history(vec![]).await;
        });
        assert_eq!(result.unwrap(), 1);
        assert_eq!(c.target_cursor(KEY).await, Some(19));
        c.start_foreground_sync().await.unwrap();
        let (_, reply) = calls.expect(rpc::GET_DIALOGS).await;
        let dialogs = p::GetDialogsResponse {
            dialogs: vec![p::Dialog {
                target: Some(TARGET),
                top_message: 9,
                ..Default::default()
            }],
            messages: vec![body(9, 4)],
            ..Default::default()
        };
        reply.send(dialogs.encode_to_vec()).unwrap();
        calls.journal(19, page(vec![], 25, Some(true))).await;
        calls.history(vec![body(9, 4)]).await;
        let reply = calls.hold_journal(25).await;
        assert_eq!(c.cloud_sync_status().await, CloudSyncStatus::CatchingUp);
        reply.send(page(vec![], 28, None).encode_to_vec()).unwrap();
        loop {
            match c.cloud_sync_status().await {
                CloudSyncStatus::Unknown => break,
                CloudSyncStatus::CatchingUp => tokio::task::yield_now().await,
                other => panic!("unexpected scan status: {other:?}"),
            }
        }
        assert_eq!(c.target_cursor(KEY).await, Some(28));
        c.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_journal_pages_never_apply_a_prefix() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (c, host, mut calls) = open(":memory:", &listener).await;
        let db = c.sqlite_storage().unwrap();
        db.save_journal(OWNER, KEY, 10).unwrap();
        let removals = |n: i64| {
            (1..=n)
                .map(|id| marker(10 + id, id, p::TargetChangeKind::Deleted))
                .collect::<Vec<_>>()
        };
        let mut bad_tail = removals(200);
        bad_tail.push(p::TargetChange {
            body_invalidated: true,
            message_revision: None,
            ..marker(211, 201, p::TargetChangeKind::Edited)
        });
        for invalid in [
            page(vec![], 10, Some(true)),
            page(vec![], 9, Some(false)),
            page(vec![edit(10, 1)], 12, Some(false)),
            page(vec![edit(11, 1), edit(11, 2)], 12, Some(false)),
            page(vec![edit(12, 1), edit(11, 2)], 12, Some(false)),
            page(vec![edit(11, 1)], 10, Some(false)),
            page(bad_tail, 220, Some(false)),
            page(
                vec![edit(11, 1), marker(12, 2, p::TargetChangeKind::Edited)],
                12,
                Some(false),
            ),
        ] {
            let (result, ()) = tokio::join!(c.reconcile_target(KEY), calls.journal(10, invalid));
            assert!(matches!(result, Err(TinkleError::SyncError(_))));
            assert_eq!(c.target_cursor(KEY).await, Some(10));
            assert!(db.cached_message_ids(OWNER, KEY).unwrap().is_empty());
        }
        let oversized = page(removals(501), 511, Some(false));
        let (result, ()) = tokio::join!(c.reconcile_target(KEY), calls.journal(10, oversized));
        assert!(matches!(result, Err(TinkleError::Codec(_))));
        assert_eq!(c.target_cursor(KEY).await, Some(10));
        c.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn removals_and_withholding_survive_reopen_but_only_the_floor_can_rehydrate() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.db");
        let path = path.to_str().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ids = [1, 2, 3];
        {
            let (c, host, mut calls) = open(path, &listener).await;
            let db = c.sqlite_storage().unwrap();
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
                calls.journal(0, page(vec![], 10, Some(true))).await;
                let seed = vec![edit(11, 1), edit(12, 2), edit(13, 3)];
                calls.journal(10, page(seed, 13, Some(true))).await;
                calls.lookup(&ids).await.send(vec![]).unwrap();
                let withdrawn = vec![
                    p::TargetChange {
                        message_revision: Some(5),
                        ..marker(14, 1, p::TargetChangeKind::Deleted)
                    },
                    p::TargetChange {
                        message_revision: Some(5),
                        ..marker(15, 2, p::TargetChangeKind::Revoked)
                    },
                    p::TargetChange {
                        body_invalidated: true,
                        message_revision: Some(6),
                        ..marker(16, 3, p::TargetChangeKind::Edited)
                    },
                ];
                let reply = calls.hold_journal(13).await;
                let before = chat.local_messages_by_id(ids.to_vec()).await.unwrap();
                assert!(before.messages.iter().all(Option::is_some));
                for id in ids {
                    assert_eq!(db.list_message_files(OWNER, KEY, id).unwrap().len(), 1);
                }
                let page = page(withdrawn, 21, Some(false));
                reply.send(page.encode_to_vec()).unwrap();
                // No lookup for any of the three body-free markers.
                calls.history(vec![]).await;
            });
            assert_eq!(result.unwrap(), 6);
            assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(21));
            assert!(db.cached_message_ids(OWNER, KEY).unwrap().is_empty());
            for id in ids {
                assert!(db.list_message_files(OWNER, KEY, id).unwrap().is_empty());
            }
            c.close().await;
            host.close().await;
        }

        let (c, host, mut calls) = open(path, &listener).await;
        let chat = c.chat(ChatId::Room(7)).unwrap();
        let db = c.sqlite_storage().unwrap();
        assert_eq!(c.target_cursor(KEY).await, Some(21));
        let reopened = chat.local_messages_by_id(ids.to_vec()).await.unwrap();
        assert!(reopened.messages.iter().all(Option::is_none));
        for revision in [None, Some(5), Some(6)] {
            let mut withheld = body(3, revision.unwrap_or(4));
            withheld.body_revision = revision;
            let stale = vec![body(1, 99), body(2, 99), withheld];
            let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
                calls.journal(21, page(vec![], 21, Some(false))).await;
                calls.history(stale.clone()).await;
                let response = p::GetMessagesResponse {
                    messages: stale,
                    ..Default::default()
                };
                let reply = calls.lookup(&ids).await;
                reply.send(response.encode_to_vec()).unwrap();
            });
            let allowed = revision == Some(6);
            assert_eq!(result.unwrap(), u64::from(allowed));
            let local = chat.local_messages_by_id(ids.to_vec()).await.unwrap();
            assert!(local.messages[..2].iter().all(Option::is_none));
            assert_eq!(
                local.messages[2].as_ref().and_then(|m| m.body_revision),
                allowed.then_some(6)
            );
            assert_eq!(local.messages[2].is_some(), allowed);
            for id in ids {
                assert_eq!(
                    db.file_refcount(OWNER, "", 1000 + id).unwrap(),
                    i64::from(id == 3 && allowed)
                );
            }
            assert_eq!(c.target_cursor(KEY).await, Some(21));
        }
        c.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

// Marker 200 is at 230, not at the page horizon or the request cursor plus 200.
// An invalidation in the prefix also changes the writer's own body-read epoch.
async fn hold_final_shard(calls: &mut Calls) -> Reply {
    calls.journal(0, page(vec![], 10, Some(true))).await;
    let mut changes = vec![p::TargetChange {
        body_invalidated: true,
        ..marker(11, 1, p::TargetChangeKind::Edited)
    }];
    changes.extend((12..210).map(|seq| marker(seq, seq, p::TargetChangeKind::Deleted)));
    changes.extend([edit(230, 2), edit(231, 3)]);
    assert_eq!(changes.len(), 201);
    calls.journal(10, page(changes, 260, Some(false))).await;
    calls.lookup(&[2]).await.send(vec![]).unwrap();
    calls.lookup(&[3]).await
}

#[tokio::test]
async fn only_the_final_shard_commits_the_horizon_and_failed_tail_resumes_on_reopen() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for interrupt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal.db");
            let path = path.to_str().unwrap();
            {
                let (c, host, mut calls) = open(path, &listener).await;
                let chat = c.chat(ChatId::Room(7)).unwrap();
                let db = c.sqlite_storage().unwrap();
                let sql = rusqlite::Connection::open(path).unwrap();
                let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
                    let tail = hold_final_shard(&mut calls).await;
                    assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(230));
                    let prefix = chat.local_messages_by_id(vec![2, 3]).await.unwrap();
                    assert_eq!(prefix.messages[0].as_ref().unwrap().text, "photo 2/4");
                    assert!(prefix.messages[1].is_none());
                    if interrupt {
                        sql.execute_batch(
                            "CREATE TRIGGER interrupt_tail BEFORE UPDATE ON checkpoints
                             WHEN NEW.cursor=260 BEGIN SELECT RAISE(ABORT,'interrupted'); END;",
                        )
                        .unwrap();
                    }
                    tail.send(vec![]).unwrap();
                    if !interrupt {
                        calls.history(vec![]).await;
                    }
                });
                if interrupt {
                    assert!(matches!(
                        result,
                        Err(TinkleError::CheckpointFailed {
                            accept_seq: 260,
                            ..
                        })
                    ));
                    assert_eq!(c.target_cursor(KEY).await, Some(230));
                    assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [2]);
                    assert!(db.list_message_files(OWNER, KEY, 3).unwrap().is_empty());
                    sql.execute_batch("DROP TRIGGER interrupt_tail").unwrap();
                } else {
                    assert_eq!(result.unwrap(), 201);
                    assert_eq!(c.target_cursor(KEY).await, Some(260));
                    assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [2, 3]);
                }
                c.close().await;
                host.close().await;
            }
            let (c, host, mut calls) = open(path, &listener).await;
            let (result, ()) = tokio::join!(c.reconcile_target(KEY), async {
                if interrupt {
                    assert_eq!(c.target_cursor(KEY).await, Some(230));
                    calls
                        .journal(230, page(vec![edit(231, 3)], 260, Some(false)))
                        .await;
                    calls.lookup(&[3]).await.send(vec![]).unwrap();
                } else {
                    calls.journal(260, page(vec![], 260, Some(false))).await;
                }
                calls.history(vec![]).await;
            });
            assert_eq!(result.unwrap(), u64::from(interrupt));
            assert_eq!(c.target_cursor(KEY).await, Some(260));
            let chat = c.chat(ChatId::Room(7)).unwrap();
            let rows = chat.local_message_page(None, 10).await.unwrap();
            assert_eq!(rows.coverage, LocalCoverage::Unknown);
            assert_eq!(rows.messages.len(), 2);
            assert_eq!(rows.messages[0].text, "photo 3/4");
            c.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn held_tail_rejects_revalidated_cache_and_same_owner_reconnect() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for reconnect in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal.db");
            let path = path.to_str().unwrap();
            let (c, mut host, mut calls) = open(path, &listener).await;
            let db = Storage::open(path).unwrap();
            let mut run = Box::pin(c.reconcile_target(KEY));
            let tail = tokio::select! {
                result = &mut run => panic!("premature completion: {result:?}"),
                tail = hold_final_shard(&mut calls) => tail,
            };
            assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(230));
            assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [2]);
            if reconnect {
                // Resume the old future only after a new socket owns this same account.
                let (result, (replacement, next)) = tokio::join!(c.reconnect(), accept(&listener));
                result.unwrap();
                drop(tail);
                host.close().await;
                host = replacement;
                calls = next;
            } else {
                let old = db.stream_state(OWNER, KEY).unwrap().generation;
                db.mark_rebuild(OWNER, KEY).unwrap();
                assert!(db.install_snapshot(OWNER, KEY, 230, 0, None).unwrap() > old);
                tail.send(vec![]).unwrap();
            }
            assert!(matches!(run.await, Err(TinkleError::Sync(_))));
            assert_eq!(c.target_cursor(KEY).await, Some(230));
            let chat = c.chat(ChatId::Room(7)).unwrap();
            assert!(chat.local_message(3).await.unwrap().messages[0].is_none());
            assert!(db.list_message_files(OWNER, KEY, 3).unwrap().is_empty());
            assert!(calls.0.try_recv().is_err());
            c.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}
