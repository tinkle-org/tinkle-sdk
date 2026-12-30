//! Returning reads with explicit reply gates and an independent SQLite observer.
use super::*;
use crate::{recent_reactions::RecentReaction, session_review_tests::support};
use p::update::Change;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods::accountservice::GET_SESSIONS;
use tokio::sync::{mpsc, oneshot};

const USER: &str = "user:42";

#[path = "community_settlement_tests.rs"]
mod community_settlement_tests;
#[path = "engagement_tests.rs"]
mod engagement_tests;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

struct Calls(mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>);

impl Calls {
    async fn recent(&mut self) -> oneshot::Sender<Outcome> {
        let (request, reply) = self.0.recv().await.unwrap();
        assert_eq!(request.method, GET_RECENT_REACTIONS);
        assert!(request.payload.is_empty());
        reply
    }

    async fn page(&mut self, changes: Vec<Change>) {
        let (r, reply) = self.0.recv().await.unwrap();
        assert_eq!(r.method, LIST_UPDATES);
        let request = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
        assert_eq!(&*request.after_checkpoint, b"cut");
        assert_eq!(request.limit, LIMIT);
        let batch = p::UpdateBatch {
            updates: changes
                .into_iter()
                .map(|change| p::Update {
                    change: Some(change),
                })
                .collect(),
            next_state: Some(p::UpdateState {
                checkpoint: b"next".as_slice().into(),
            }),
        };
        reply
            .send(Outcome::Payload(
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::Complete(batch)),
                }
                .encode_to_vec(),
            ))
            .unwrap();
    }
}

async fn run(
    test: impl AsyncFnOnce(&Client, &Client, &Pass, &Storage, &rusqlite::Connection, &mut Calls),
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel(2);
    let server = tokio::spawn(async move {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let outcome = if r.method == GET_SESSIONS {
                    Outcome::Payload(vec![])
                } else {
                    let (reply, wait) = oneshot::channel();
                    tx.send((r, reply)).await.unwrap();
                    wait.await.unwrap()
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    let client = Client::new_sqlite(
        cfg,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db.clone(),
    );
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    let host = server.await.unwrap();
    let g = client.session_generation().unwrap();
    let reader = client
        .for_application_scope(client.reconcile_epoch(), g.source_revision)
        .for_session_generation(g);
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 41,
    };
    pass.begin(&db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    let mut calls = Calls(rx);
    timeout(
        Duration::from_secs(4),
        test(&client, &reader, &pass, &db, &sql, &mut calls),
    )
    .await
    .unwrap();
    assert!(calls.0.is_empty());
    client.close().await;
    host.close().await;
}

fn choice(id: i64, version: Option<u64>) -> p::Reaction {
    p::Reaction {
        emoticon: "⭐".into(),
        custom_emoji_id: id,
        asset_version: version,
    }
}

fn choices() -> Outcome {
    Outcome::Payload(
        p::GetRecentReactionsResponse {
            reactions: vec![
                choice(i64::MAX, Some(u64::MAX)),
                choice(0, None),
                choice(i64::MAX, Some(1)),
            ],
        }
        .encode_to_vec(),
    )
}

fn hint() -> Change {
    Change::RecentReactionsChanged(p::RecentReactionsChanged {})
}

fn count(sql: &rusqlite::Connection, table: &str) -> i64 {
    sql.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[test]
fn recent_reactions_nonempty_hint_blocks_page_without_hiding_access_sibling() {
    // A field inside the empty hint must not be discarded during decoding.
    let access = Change::ConversationAccessChanged(p::ConversationAccessChanged {
        target: Some(parse_target_key("target:user:7").unwrap()),
    });
    let mut batch = p::UpdateBatch {
        updates: vec![p::Update {
            change: Some(access.clone()),
        }],
        next_state: Some(p::UpdateState {
            checkpoint: b"next".as_slice().into(),
        }),
    }
    .encode_to_vec();
    batch.extend([10, 4, 90, 2, 8, 1]);
    let mut wire = vec![18];
    prost::encoding::encode_varint(batch.len() as u64, &mut wire);
    wire.extend(batch);
    let p::list_updates_response::Result::Complete(decoded) = decode(&wire).unwrap() else {
        panic!()
    };
    assert_eq!(decoded.updates[0].change, Some(access));
    assert!(decoded.updates[1].change.is_none());
}

#[tokio::test]
async fn recent_reactions_changed_coalesces_and_commits_exact_private_order() {
    run(async |client, reader, pass, db, sql, calls| {
        let old = db.capture_dialog_scope(USER).unwrap();
        let search = db.capture_search_snapshot(USER).unwrap();
        let before = client.local_chats(1).await.unwrap().revision;
        assert!(client.load_recent_reactions(0).await.is_err());
        assert!(client.load_recent_reactions(7).await.is_err());
        let (result, ()) = tokio::join!(client.load_recent_reactions(42), async {
            calls.recent().await.send(choices()).unwrap();
        });
        assert!(matches!(result.unwrap().as_slice(), [
            RecentReaction::Custom { custom_emoji_id: i64::MAX, asset_version: u64::MAX, emoticon },
            RecentReaction::Plain { emoticon: plain },
            RecentReaction::Custom { custom_emoji_id: i64::MAX, asset_version: 1, .. },
        ] if emoticon == "⭐" && plain == emoticon));
        assert_eq!(count(sql, "recipient_recent_reactions_v1"), 0);
        assert_eq!(db.capture_dialog_scope(USER).unwrap(), old);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![hint(), hint()]).await;
            calls.recent().await.send(choices()).unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let position = reader.position(pass).await.unwrap();
        assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
        assert!(position.pending() == Pending::None);
        let deployment = reader.recipient_deployment().await.unwrap();
        let rows: Vec<_> = sql
            .prepare(
                "SELECT emoticon,custom_emoji_id,asset_version FROM recipient_reaction_items_v1
            WHERE principal=? AND deployment=? ORDER BY ordinal",
            )
            .unwrap()
            .query_map((USER, deployment), |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<[u8; 8]>>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                ("⭐".into(), Some(i64::MAX), Some(u64::MAX.to_be_bytes())),
                ("⭐".into(), None, None),
                ("⭐".into(), Some(i64::MAX), Some(1u64.to_be_bytes())),
            ]
        );
        let current = db.capture_dialog_scope(USER).unwrap();
        assert_eq!(current.incarnation(), old.incarnation());
        assert_eq!(db.capture_search_snapshot(USER).unwrap(), search);
        assert!(client.local_chats(1).await.unwrap().revision > before);
        for table in [
            "files",
            "entity_files",
            "message_files",
            "outgoing_jobs",
            "checkpoints",
            "cloud_work",
            "messages",
            "dialogs",
        ] {
            assert_eq!(count(sql, table), 0, "{table}");
        }
    })
    .await;
}

#[tokio::test]
async fn denial_withholds_committed_choices_and_retry_starts_at_the_original_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let recent = || p::Update {
        change: Some(hint()),
    };
    let db = open();
    let (client, mut server) = own_dialog_tests::connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 81,
    };
    pass.begin(&db).unwrap();
    for action in [Transition::Cut(b"cut"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, action, || true)
            .unwrap();
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"stored", vec![recent()]).await;
        server
            .request(GET_RECENT_REACTIONS, p::GetRecentReactionsRequest {})
            .await
            .send(choices())
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    let old = client.local_recent_reactions().await.unwrap();
    assert_eq!(old.choices.unwrap().len(), 3);
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"stored", b"untrusted", vec![recent(), recent()])
            .await;
        own_dialog_tests::deny(
            server
                .request(GET_RECENT_REACTIONS, p::GetRecentReactionsRequest {})
                .await,
        );
    });
    assert!(matches!(step, Err(e) if e.code() == crate::ErrorCode::PermissionDenied));
    assert!(client.local_recent_reactions().await.is_err());
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(&b"stored"[..])
    );
    server.close(client).await;
    drop((reader, db));

    // A different installation of the same account cannot adopt these choices.
    let db = open();
    let (other, peer) = own_dialog_tests::connected_as(db.clone(), 9).await;
    assert!(other
        .local_recent_reactions()
        .await
        .unwrap()
        .choices
        .is_none());
    peer.close(other).await;
    let (client, mut server) = own_dialog_tests::connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass { id: 82, ..pass };
    pass.begin(&db).unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"stored", b"next", vec![recent()]).await;
        server
            .request(GET_RECENT_REACTIONS, p::GetRecentReactionsRequest {})
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert!(client
        .local_recent_reactions()
        .await
        .unwrap()
        .choices
        .unwrap()
        .is_empty());
    server.reset(&reader, &pass).await;
    assert!(client
        .local_recent_reactions()
        .await
        .unwrap()
        .choices
        .is_none());
    server.close(client).await;
}

#[tokio::test]
async fn recent_reactions_failure_and_sql_rollback_keep_prior_page_for_retry() {
    run(async |_, reader, pass, db, sql, calls| {
        let message = Change::MessageAdded(p::MessageAdded {
            message: Some(p::Message {
                target: Some(parse_target_key("target:user:7").unwrap()),
                message_id: 11,
                from_id: 7,
                body_revision: Some(1),
                accept_seq: Some(2),
                ..Default::default()
            }),
        });
        let (step, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.page(vec![
                hint(),
                Change::ScheduledMessagesChanged(Default::default())
            ])
        );
        assert!(step.is_err());
        sql.execute_batch(
            "CREATE TRIGGER abort_recents BEFORE UPDATE OF checkpoint ON recipient_updates_v1
             WHEN EXISTS(SELECT 1 FROM recipient_reaction_items_v1)
             BEGIN SELECT RAISE(ABORT,'rollback'); END;",
        )
        .unwrap();
        let refused = Outcome::Error(RpcError {
            code: 14,
            message: "private".into(),
        });
        for (case, response) in [refused, Outcome::Payload(vec![10, 0]), choices()]
            .into_iter()
            .enumerate()
        {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(vec![message.clone(), hint()]).await;
                calls.recent().await.send(response).unwrap();
            });
            match case {
                0 => assert!(matches!(
                    step,
                    Err(TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }))
                        if !message.contains("private")
                )),
                1 => assert!(matches!(step, Err(TinkleError::Codec(_)))),
                _ => assert!(matches!(step, Err(TinkleError::CursorStore(_)))),
            }
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
            for table in [
                "recipient_recent_reactions_v1",
                "recipient_reaction_items_v1",
                "messages",
            ] {
                assert_eq!(count(sql, table), 0);
            }
        }
        sql.execute_batch("DROP TRIGGER abort_recents").unwrap();
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![message, hint()]).await;
            calls.recent().await.send(choices()).unwrap();
        });
        assert!(matches!(step, Ok(Step::Rescan)));
        assert_eq!(db.cached_message_ids(USER, "target:user:7").unwrap(), [11]);
        assert_eq!(count(sql, "recipient_reaction_items_v1"), 3);
    })
    .await;
}

#[tokio::test]
async fn recent_reactions_held_reads_reject_wipe_and_generation_loss() {
    run(async |client, reader, pass, db, sql, calls| {
        let (result, ()) = tokio::join!(client.load_recent_reactions(42), async {
            let tx = calls.recent().await;
            db.clear_principal(USER).unwrap();
            tx.send(choices()).unwrap();
        });
        assert!(result.is_err());
        let mut next = pass.clone();
        next.incarnation = db.principal_cache_incarnation(USER).unwrap();
        next.begin(db).unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&next)
                .await
                .unwrap()
                .commit(db, change, || true)
                .unwrap();
        }
        let (step, ()) = tokio::join!(reader.update_step(&next, true), async {
            calls.page(vec![hint()]).await;
            let tx = calls.recent().await;
            let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 2).unwrap();
            enrollment.active_user_id = Some(42);
            client
                .replace_trust_source(TrustSource::Returning {
                    trust: support::trust(),
                    enrollment,
                })
                .await
                .unwrap();
            let _ = tx.send(choices());
        });
        assert!(step.is_err());
        assert_eq!(count(sql, "recipient_recent_reactions_v1"), 0);
        let cut: Vec<u8> = sql
            .query_row("SELECT checkpoint FROM recipient_updates_v1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(cut, b"cut");
    })
    .await;
}
