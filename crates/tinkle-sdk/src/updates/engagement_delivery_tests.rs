use super::*;
use tokio::sync::Notify;
use Writer::*;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Writer {
    Replace,
    Set,
    Miss,
    Vote,
    Close,
    Direct(&'static str),
}

const WRITERS: [Writer; 8] = [
    Replace,
    Set,
    Miss,
    Vote,
    Close,
    Direct(rpc::SEND_REACTION),
    Direct(rpc::SEND_VOTE),
    Direct(rpc::CLOSE_POLL),
];

impl Writer {
    fn method(self) -> &'static str {
        match self {
            Replace | Set | Miss => rpc::SEND_REACTION,
            Vote => rpc::SEND_VOTE,
            Close => rpc::CLOSE_POLL,
            Direct(path) => path,
        }
    }

    fn receipt(self, valid: bool) -> p::Message {
        match self.method() {
            rpc::SEND_VOTE => poll_body(2, false, if valid { &[0] } else { &[1] }, false),
            rpc::CLOSE_POLL => poll_body(2, false, &[], valid),
            _ if valid => plain(2),
            _ => reacted(2),
        }
    }

    fn wire(self, valid: bool) -> Vec<u8> {
        self.disclosure(Some(self.receipt(valid)))
    }

    fn disclosure(self, message: Option<p::Message>) -> Vec<u8> {
        let target = body(1, 1).target;
        let tag = if self.method() == rpc::CLOSE_POLL {
            2
        } else {
            4
        };
        let mut bytes = message
            .map(|m| field(1, m.encode_to_vec()))
            .unwrap_or_default();
        if tag == 4 {
            let user = p::User {
                user_type: Some(p::user::UserType::Data(p::user::UserData {
                    id: 7,
                    name: Some("peer".into()),
                    ..Default::default()
                })),
            };
            bytes.extend(field(2, user.encode_to_vec()));
        }
        let add = |rev| {
            Change::MessageAdded(p::MessageAdded {
                message: Some(body(4, rev)),
            })
        };
        let remove = Change::MessagesRemoved(p::MessagesRemoved {
            target,
            removals: vec![p::MessageRemoval {
                message_id: 3,
                scope: 1,
                message_revision: None,
            }],
        });
        for change in [add(5), remove, add(5), hint(), add(2)] {
            bytes.extend(field(
                tag,
                p::Update {
                    change: Some(change),
                }
                .encode_to_vec(),
            ));
        }
        bytes.extend(field(tag, field(999, [])));
        bytes
    }

    fn seed(self, db: &Storage) {
        if self != Miss {
            put(db, &body(1, 1));
        }
        put(db, &poll_body(1, false, &[], false));
        put(db, &body(3, 1));
        db.save_journal(USER, ROOM, 71).unwrap();
    }

    async fn send(self, c: &Client) -> Result<Option<p::Message>, SendError> {
        let chat = c.chat(ChatId::Room(7))?;
        let target = body(1, 1).target;
        let api = c.messages();
        match self {
            Replace => {
                chat.replace_reactions(1, vec![replacements().remove(0)], false, false)
                    .await?
            }
            Set | Miss => {
                c.set_message_reaction(42, target.unwrap(), 1, Some("⭐".into()), false)
                    .await?
            }
            Vote => {
                let poll = chat.local_poll(2).await?.poll.unwrap();
                chat.vote_poll(2, vec![poll.options[0].handle.clone()])
                    .await?;
            }
            Close => chat.close_poll(2).await?,
            Direct(rpc::SEND_REACTION) => {
                return Ok(api
                    .send_reaction(p::SendReactionRequest {
                        target,
                        message_id: 1,
                        reactions: vec![choice(0, None)],
                        ..Default::default()
                    })
                    .await?
                    .message)
            }
            Direct(rpc::SEND_VOTE) => {
                return Ok(api
                    .send_vote(p::SendVoteRequest {
                        target,
                        message_id: 2,
                        options: vec![vec![255, 0].into()],
                    })
                    .await?
                    .message)
            }
            Direct(rpc::CLOSE_POLL) => {
                return Ok(api
                    .close_poll(p::ClosePollRequest {
                        target,
                        message_id: 2,
                    })
                    .await?
                    .message)
            }
            _ => unreachable!(),
        }
        Ok(None)
    }

    async fn held(
        self,
        calls: &mut Calls,
        work: &mut (impl std::future::Future + Unpin),
    ) -> (RpcRequest, oneshot::Sender<Outcome>) {
        let pair = tokio::select! {
            _ = work => panic!("{self:?} finished before dispatch"),
            call = calls.0.recv() => call.unwrap(),
        };
        assert_eq!(pair.0.method, self.method());
        let target = body(1, 1).target;
        let expected = match self.method() {
            rpc::SEND_VOTE => p::SendVoteRequest {
                target,
                message_id: 2,
                options: vec![vec![255, 0].into()],
            }
            .encode_to_vec(),
            rpc::CLOSE_POLL => p::ClosePollRequest {
                target,
                message_id: 2,
            }
            .encode_to_vec(),
            _ => {
                let r = p::SendReactionRequest::decode(&*pair.0.payload).unwrap();
                if matches!(self, Direct(_)) {
                    assert!(r.operation_id.is_empty());
                } else {
                    assert!(crate::community::valid_operation_key(&r.operation_id));
                }
                p::SendReactionRequest {
                    target,
                    message_id: 1,
                    reactions: vec![choice(0, None)],
                    operation_id: r.operation_id,
                    ..Default::default()
                }
                .encode_to_vec()
            }
        };
        assert!(pair.0.payload == expected, "{self:?}");
        pair
    }
}

fn source(version: u64) -> TrustSource {
    let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], version).unwrap();
    enrollment.active_user_id = Some(42);
    TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    }
}

async fn replace(c: &Client, session: bool) {
    if session {
        c.replace_trust_source(source(2)).await.unwrap();
    } else {
        c.set_principal_user_id(43).await;
    }
    c.set_principal_user_id(42).await;
}

// The legacy Returning fixture has no protected directory. Bind it before
// connecting here so a positive user is observable through the public read.
async fn connected(
    db: Arc<Storage>,
    directory: bool,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        source(1),
        db,
    );
    c.set_principal_user_id(42).await;
    if directory {
        let (store, status) =
            crate::enrollment::review_tests::fixture_store(&c, 4_102_444_800).await;
        c.bind_enrollment_store(store.clone()).await.unwrap();
        c.retirement
            .bind(support::trust(), &status, store, false, true);
        c.arm_retirement_schedule().await;
    }
    let (tx, rx) = mpsc::channel(4);
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let server = async {
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            async move {
                let outcome = if r.method == GET_SESSIONS {
                    Outcome::Payload(vec![])
                } else {
                    let (reply, wait) = oneshot::channel();
                    tx.send((r, reply)).await.unwrap();
                    wait.await.unwrap_or(Outcome::Payload(vec![]))
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (result, host) = tokio::join!(c.connect(), server);
    result.unwrap();
    (c, host, Calls(rx))
}

#[tokio::test]
async fn mixed_receipt_sidecars_and_rollback() {
    for writer in WRITERS {
        for case in [
            "success",
            "duplicate receipt",
            "wrong choice",
            "omitted",
            "rollback",
            "bad sidecar",
        ] {
            if matches!(writer, Direct(_) | Miss) && case == "rollback"
                || writer.method() == rpc::CLOSE_POLL && case == "bad sidecar"
            {
                continue;
            }
            timeout(Duration::from_secs(6), async {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("cache");
                let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
                let sql = rusqlite::Connection::open(&path).unwrap();
                writer.seed(&db);
                let (c, host, mut calls) = connected(db.clone(), true).await;
                // The final read alone would miss a transient grant followed by a withdrawal.
                sql.execute_batch(
                    "CREATE TABLE grants(id INTEGER);
                     CREATE TRIGGER observe_grant AFTER INSERT ON directory_v1
                     WHEN NEW.user_id=7 AND NEW.basic IS NOT NULL
                     BEGIN INSERT INTO grants VALUES(NEW.user_id); END;",
                ).unwrap();
                let mut work = Box::pin(writer.send(&c));
                let (req, tx) = writer.held(&mut calls, &mut work).await;
                let mut wire = writer.wire(case != "wrong choice");
                if case == "omitted" {
                    wire = writer.disclosure(None);
                } else if case == "duplicate receipt" {
                    wire.extend(field(1, []));
                } else if case == "bad sidecar" {
                    // Conflicting User oneof: never trust a merged disclosure.
                    let empty = p::User { user_type: Some(p::user::UserType::Empty(p::user::Empty { id: 8 })) };
                    let data = p::User { user_type: Some(p::user::UserType::Data(p::user::UserData { id: 8, name: Some("other".into()), ..Default::default() })) };
                    wire.extend(field(2, joined([empty.encode_to_vec(), data.encode_to_vec()])));
                } else if case == "rollback" {
                    sql.execute_batch("CREATE TRIGGER reject_receipt BEFORE INSERT ON messages WHEN NEW.message_id IN (1,2) BEGIN SELECT RAISE(ABORT,'blocked'); END;").unwrap();
                }
                tx.send(Outcome::Payload(wire)).unwrap();
                let result = work.await;
                let direct = matches!(writer, Direct(_));
                let success = matches!(case, "success" | "bad sidecar") || direct && case == "omitted";
                match case {
                    "success" | "bad sidecar" => assert_eq!(result.unwrap(), direct.then(|| writer.receipt(true))),
                    "omitted" if direct => assert_eq!(result.unwrap(), None),
                    "duplicate receipt" => assert!(matches!(result, Err(SendError::Rpc(TinkleError::Codec(_))))),
                    "wrong choice" if direct => assert!(matches!(result, Err(SendError::Rpc(TinkleError::Codec(_)))), "{writer:?}"),
                    "wrong choice" | "omitted" => assert!(matches!(result, Err(SendError::Conflict))),
                    _ => assert!(matches!(result, Err(SendError::Storage)), "{writer:?}: {result:?}"),
                }
                // The final directory check is nonblocking. Retry only a
                // refused local delivery under the same session and fence.
                let socket = c.session_generation().unwrap();
                let scope = crate::client::self_profile::account_scope(&c, 42).await.unwrap();
                let directory = db.directory_fence(USER, &scope).unwrap();
                let user = loop {
                    match c.local_users(42, vec![7, 8]).await {
                        Err(TinkleError::Sync(reason)) if reason == "directory scope changed" => {
                            assert!(c.session_state.active_on(&socket));
                            assert!(db.directory_fence(USER, &scope).unwrap() == directory);
                            tokio::task::yield_now().await;
                        }
                        value => break value.unwrap(),
                    }
                };
                drop(socket);
                assert!(!matches!(user[1], crate::LocalUser::Visible { .. }));
                let granted = success && case != "bad sidecar" && writer.method() != rpc::CLOSE_POLL;
                assert_eq!(count(&sql, "grants"), i64::from(granted), "{writer:?}: {case}");
                if granted {
                    assert!(matches!(&user[0], crate::LocalUser::Visible { profile } if profile.user_id == 7 && profile.name.as_deref() == Some("peer")));
                } else {
                    assert!(!matches!(user[0], crate::LocalUser::Visible { .. }), "{writer:?}: {case}");
                }
                assert_eq!(stored(&db, 4), success.then(|| body(4, 5)));
                assert!(stored(&db, 3).is_none());
                assert_eq!(count(&sql, "engagement_refresh_v1 WHERE message_id=0"), i64::from(success));
                c.close().await;
                host.close().await;
                assert!(calls.0.is_empty());
                drop((c, db, sql));
                let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
                let (c, host, calls) = connected(db.clone(), true).await;
                c.account().get_sessions().await.unwrap();
                let sql = rusqlite::Connection::open(&path).unwrap();
                if !success && matches!(writer, Replace | Set | Miss) {
                    assert!(retained(&sql) == req.payload);
                } else {
                    assert_eq!(count(&sql, "community_intent_v1"), 0);
                }
                assert_eq!(stored(&db, 4), success.then(|| body(4, 5)));
                assert!(stored(&db, 3).is_none());
                assert_eq!(stored(&db, 1), match writer {
                    Miss => None,
                    Set | Replace if success => Some(plain(2)),
                    _ => Some(body(1, 1)),
                });
                let poll = if success && matches!(writer, Vote | Close) { writer.receipt(true) } else { poll_body(1, false, &[], false) };
                assert_eq!(stored(&db, 2), Some(poll));
                assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
                c.close().await;
                host.close().await;
                assert!(calls.0.is_empty());
            }).await.unwrap_or_else(|_| panic!("{writer:?}: {case}"));
        }
    }
}

#[tokio::test]
async fn held_dispatch_refusal_loss_drop_and_replacement() {
    for writer in WRITERS {
        for case in ["denied", "unavailable", "drop", "account", "session"] {
            run(async |c, _, _, db, sql, calls| {
                writer.seed(db);
                let socket = c.session_generation().unwrap();
                let mut work = Box::pin(writer.send(c));
                let (req, tx) = writer.held(calls, &mut work).await;
                match case {
                    "denied" | "unavailable" => {
                        let code = if case == "denied" {
                            crate::ErrorCode::PermissionDenied
                        } else {
                            crate::ErrorCode::Unavailable
                        };
                        tx.send(Outcome::Error(RpcError {
                            code: code as i32,
                            message: "private diagnostic".into(),
                        }))
                        .unwrap();
                        let Err(SendError::Rpc(e)) = work.await else {
                            panic!("{writer:?}: {case}")
                        };
                        assert_eq!(e.code(), code);
                        if !matches!(writer, Direct(_)) {
                            assert!(!e.to_string().contains("private diagnostic"));
                        }
                    }
                    "drop" => {
                        drop(work);
                        let _ = tx.send(Outcome::Payload(writer.wire(true)));
                        c.account().get_sessions().await.unwrap();
                    }
                    _ => {
                        replace(c, case == "session").await;
                        let _ = tx.send(Outcome::Payload(writer.wire(true)));
                        assert!(work.await.is_err(), "{writer:?}: {case}");
                    }
                }
                drop(socket.engagement_dispatch.write().await);
                assert_eq!(stored(db, 1), (writer != Miss).then(|| body(1, 1)));
                assert_eq!(stored(db, 2), Some(poll_body(1, false, &[], false)));
                assert_eq!(stored(db, 3), Some(body(3, 1)));
                assert!(stored(db, 4).is_none());
                assert_eq!(
                    count(sql, "engagement_refresh_v1"),
                    i64::from(!matches!(writer, Direct(_))),
                    "{writer:?}: {case}"
                );
                if matches!(writer, Replace | Set | Miss) {
                    assert!(retained(sql) == req.payload);
                } else {
                    assert_eq!(count(sql, "community_intent_v1"), 0);
                }
                assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
                assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
            })
            .await;
        }
    }
}

#[tokio::test]
async fn transport_loss_after_dispatch_reopens_for_reads_only() {
    for writer in WRITERS {
        timeout(Duration::from_secs(10), transport_loss(writer))
            .await
            .unwrap_or_else(|_| panic!("{writer:?}: transport loss or recovery stalled"));
    }
}

async fn transport_loss(writer: Writer) {
    use tinkle_sdk_storage::updates::EngagementRead;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engagement.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let identity = db.authored_cache_identity().unwrap();
    let (c, host, mut calls) = connected(db.clone(), false).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        id: 41,
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        pass.position(&db, &deployment)
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    // The initial cut invalidates existing bodies. Seed the rebuilt projection.
    writer.seed(&db);
    let mut work = Box::pin(writer.send(&c));
    let (request, held) = writer.held(&mut calls, &mut work).await;
    // The peer has received the exact request. Keep the reply blocked until
    // the caller observes the broken connection, never an RPC status.
    host.suspend();
    let error = work.await.unwrap_err();
    assert!(
        matches!(&error, SendError::Rpc(e) if e.is_unknown_outcome()),
        "{writer:?}: {error:?}"
    );
    drop(held);
    c.close().await;
    host.close().await;
    assert!(calls.0.is_empty());
    drop((c, db, calls));

    let db = Arc::new(Storage::open_existing(path.to_str().unwrap(), &identity).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    let (c, host, mut calls) = connected(db.clone(), false).await;
    assert_eq!(deployment, c.recipient_deployment().await.unwrap());
    let reaction = writer.method() == rpc::SEND_REACTION;
    let current = writer.receipt(true);
    let id = current.message_id;
    let pending = || db.next_engagement_refresh(USER, &deployment, 0).unwrap();
    let check_intent = || {
        if matches!(writer, Replace | Set | Miss) {
            assert!(retained(&sql) == request.payload);
        } else {
            assert_eq!(count(&sql, "community_intent_v1"), 0);
        }
    };
    check_intent();
    assert_eq!(count(&sql, "engagement_dispatch_v1"), 0);
    assert_eq!(stored(&db, 1), (writer != Miss).then(|| body(1, 1)));
    assert_eq!(stored(&db, 2), Some(poll_body(1, false, &[], false)));
    if matches!(writer, Direct(_)) {
        // Direct facades own no repair reservation. Drive an independent read
        // through supervision instead of checking an idle connection.
        assert!(pending().is_none());
        assert!(!db.message_repairs_pending(USER, &deployment).unwrap());
        let read = if reaction {
            EngagementRead::Reactions { recents: false }
        } else {
            EngagementRead::Poll
        };
        db.capture_dialog_scope(USER)
            .unwrap()
            .reserve_engagement_read(&db, &deployment, ROOM, id, read, || true)
            .unwrap();
    }
    let job = pending().unwrap();
    assert_eq!((job.target.as_str(), job.message_id), (ROOM, id));
    assert_eq!((job.force_reactions, job.force_poll), (reaction, !reaction));
    if writer == Miss {
        // The retained request alone cannot grant access to an uncached body.
        put(&db, &body(1, 1));
    }
    assert!(calls.0.is_empty());
    let sub = c.subscribe_chat_revisions(42).await.unwrap();
    let before = sub.next().await.unwrap().unwrap();
    c.start(vec![]).await.unwrap();
    let mut exact = false;
    while !exact || pending().is_some() || db.message_repairs_pending(USER, &deployment).unwrap() {
        let (r, reply) = tokio::select! {
            call = calls.0.recv() => call.unwrap(),
            _ = sleep(Duration::from_millis(10)) => continue,
        };
        let target = current.target;
        let bytes = match r.method.as_str() {
            rpc::GET_MESSAGES if reaction && !exact => {
                assert_eq!(
                    r.payload,
                    p::GetMessagesRequest {
                        target,
                        message_ids: vec![id]
                    }
                    .encode_to_vec()
                );
                exact = true;
                p::GetMessagesResponse {
                    messages: vec![current.clone()],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_POLL_RESULTS if !reaction && !exact => {
                assert_eq!(
                    r.payload,
                    p::GetPollResultsRequest {
                        target,
                        message_id: id
                    }
                    .encode_to_vec()
                );
                exact = true;
                p::GetPollResultsResponse {
                    message: Some(current.clone()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_HISTORY => p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::LIST_MESSAGE_CHANGES => p::ListMessageChangesResponse {
                last_accept_seq: 71,
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::LIST_MESSAGE_REACTIONS | rpc::BATCH_GET_MESSAGE_REACTIONS => vec![],
            other => panic!("{writer:?}: unexpected recovery RPC {other}"),
        };
        reply.send(Outcome::Payload(bytes)).unwrap();
    }
    assert!(sub.next().await.unwrap().unwrap().revision > before.revision);
    assert_eq!(stored(&db, id), Some(current));
    check_intent();
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
    assert_eq!(
        count(&sql, "recipient_updates_v1 WHERE checkpoint=X'637574'"),
        1
    );
    assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
    c.close().await;
    host.close().await;
    while let Ok((r, _)) = calls.0.try_recv() {
        assert!(matches!(
            r.method.as_str(),
            rpc::LIST_MESSAGE_REACTIONS | rpc::BATCH_GET_MESSAGE_REACTIONS
        ));
    }
}

#[tokio::test]
async fn committed_revision_cannot_escape_account_or_session_replacement() {
    for writer in WRITERS {
        for session in [false, true] {
            run(async |c, reader, pass, db, _, calls| {
                writer.seed(db);
                let sub = c.subscribe_chat_revisions(42).await.unwrap();
                let before = sub.next().await.unwrap().unwrap();
                let mut work = Box::pin(writer.send(c));
                let (_, tx) = writer.held(calls, &mut work).await;
                tx.send(Outcome::Payload(writer.wire(true))).unwrap();
                work.await.unwrap();
                assert_eq!(stored(db, 4), Some(body(4, 5)));
                assert!(
                    db.chat_revision(USER, pass.incarnation, None)
                        .unwrap()
                        .unwrap()
                        > before.revision
                );
                assert_eq!(
                    reader.position(pass).await.unwrap().checkpoint(),
                    Some(b"cut".as_slice())
                );
                let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let mut pull =
                    Box::pin(crate::chats::engagement::held_revision(gates.clone(), &sub));
                tokio::select! {
                    _ = &mut pull => panic!("revision bypassed barrier"),
                    _ = gates.0.notified() => (),
                }
                replace(c, session).await;
                gates.1.notify_one();
                assert_eq!(pull.await.unwrap(), None);
                assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
            })
            .await;
        }
    }
}

fn stored(db: &Storage, id: i64) -> Option<p::Message> {
    let snapshot = db.capture_search_snapshot(USER).unwrap();
    db.search_reference(&snapshot, ROOM, id)
        .unwrap()
        .map(|b| p::Message::decode(&*b).unwrap())
}

#[tokio::test]
async fn original_boundary_excludes_a_sibling_invalidated_in_flight() {
    for writer in [Replace, Set, Miss, Vote, Close] {
        run(async |c, _, _, db, sql, calls| {
            writer.seed(db);
            let mut work = Box::pin(writer.send(c));
            let (_, tx) = writer.held(calls, &mut work).await;
            let key = "target:room:8";
            let marker = tinkle_sdk_storage::CacheOps {
                body_invalidations: vec![(key.into(), 5, 7)],
                ..Default::default()
            };
            let scope = db.capture_message_scope(USER, key).unwrap();
            db.apply_journal_page_with_scope(USER, key, &marker, 11, &scope)
                .unwrap();
            let stale = p::Message {
                target: Some(parse_target_key(key).unwrap()),
                ..body(5, 7)
            };
            let added = p::MessageAdded {
                message: Some(stale),
            };
            let mut wire = writer.wire(true);
            wire.extend(field(
                if writer == Close { 2 } else { 4 },
                field(1, added.encode_to_vec()),
            ));
            tx.send(Outcome::Payload(wire)).unwrap();
            work.await.unwrap();
            assert_eq!(stored(db, 4), Some(body(4, 5)));
            assert!(db.cached_message_ids(USER, key).unwrap().is_empty());
            assert_eq!(db.load_journal(USER, key).unwrap(), Some(11));
            assert_eq!(
                count(sql, "message_repairs_v1 WHERE target='target:room:8'"),
                1
            );
        })
        .await;
    }
}

#[tokio::test]
async fn matching_withdrawal_blocks_confirmation_and_positive_siblings() {
    for writer in WRITERS {
        run(async |c, _, _, db, sql, calls| {
            writer.seed(db);
            let mut work = Box::pin(writer.send(c));
            let (req, tx) = writer.held(calls, &mut work).await;
            let mut wire = writer.wire(true);
            let access = field(27, field(1, scalar(2, 7)));
            wire.extend(field(
                if writer.method() == rpc::CLOSE_POLL {
                    2
                } else {
                    4
                },
                access,
            ));
            tx.send(Outcome::Payload(wire)).unwrap();
            if matches!(writer, Direct(_)) {
                assert!(
                    matches!(work.await, Err(SendError::Rpc(TinkleError::Codec(_)))),
                    "{writer:?}"
                );
            } else {
                assert!(matches!(work.await, Err(SendError::Conflict)), "{writer:?}");
            }
            assert!(!db.stream_state(USER, ROOM).unwrap().valid);
            assert_eq!(count(sql, "engagement_refresh_v1 WHERE message_id=0"), 0);
            if matches!(writer, Replace | Set | Miss) {
                assert!(retained(sql) == req.payload);
            }
        })
        .await;
    }
}

#[tokio::test]
async fn direct_disclosure_must_match_the_request_before_routing() {
    let mut accepted = vec![];
    for method in [rpc::SEND_REACTION, rpc::SEND_VOTE, rpc::CLOSE_POLL] {
        let writer = Direct(method);
        for case in [
            "choice",
            "message",
            "target",
            "sender",
            "projection",
            "revision",
            "pending",
        ] {
            run(async |c, _, _, db, sql, calls| {
                writer.seed(db);
                let mut work = Box::pin(writer.send(c));
                let (_, tx) = writer.held(calls, &mut work).await;
                let mut m = writer.receipt(case != "choice");
                match case {
                    "message" => m.message_id = 9,
                    "target" => m.target = Some(parse_target_key("target:user:7").unwrap()),
                    "sender" => m.from_id = if method == rpc::CLOSE_POLL { 43 } else { 0 },
                    "projection" => m = body(m.message_id, 2),
                    "revision" => m.body_revision = Some(0),
                    "pending" => m.accept_seq = None,
                    _ => (),
                }
                tx.send(Outcome::Payload(writer.disclosure(Some(m))))
                    .unwrap();
                if !matches!(work.await, Err(SendError::Rpc(TinkleError::Codec(_))))
                    || stored(db, 4).is_some()
                    || count(sql, "engagement_refresh_v1") != 0
                {
                    accepted.push((method, case));
                }
                assert!(stored(db, 3).is_none());
                assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71));
            })
            .await;
        }
    }
    assert!(accepted.is_empty(), "invalid disclosures: {accepted:?}");
}

#[tokio::test]
async fn wipe_after_receipt_commit_fences_final_success() {
    for writer in [Vote, Close, Replace, Set, Miss] {
        run(async |c, _, _, db, sql, calls| {
            writer.seed(db);
            let mut work = Box::pin(writer.send(c));
            let (_, tx) = writer.held(calls, &mut work).await;
            sql.execute_batch("BEGIN IMMEDIATE").unwrap();
            tx.send(Outcome::Payload(writer.wire(true))).unwrap();
            while c.checkpoint_save.try_lock().is_ok()
                || db.try_capture_live_message_scope(USER).unwrap().is_some()
            {
                assert!(futures_util::poll!(&mut work).is_pending());
                tokio::task::yield_now().await;
            }
            sql.execute_batch("ROLLBACK").unwrap();
            // Let only the blocking commit run, not the waiter that delivers it.
            drop(c.checkpoint_save.lock().await);
            assert_eq!(count(sql, "community_intent_v1"), 0);
            if writer != Miss {
                let reply = writer.receipt(true);
                assert_eq!(stored(db, reply.message_id), Some(reply));
            }
            db.clear_principal(USER).unwrap();
            writer.seed(db);
            assert!(
                matches!(work.await, Err(SendError::ScopeChanged)),
                "{writer:?}"
            );
            assert!(stored(db, 4).is_none());
            assert_eq!(stored(db, 3), Some(body(3, 1)));
            assert_eq!(count(sql, "engagement_refresh_v1"), 0);
        })
        .await;
    }
}

#[tokio::test]
async fn wiped_cache_excludes_late_bodies_and_withdrawals() {
    let mut stale = Vec::new();
    for writer in WRITERS {
        run(async |c, _, _, db, sql, calls| {
            writer.seed(db);
            let mut work = Box::pin(writer.send(c));
            let (_, tx) = writer.held(calls, &mut work).await;
            db.clear_principal(USER).unwrap();
            writer.seed(db);
            tx.send(Outcome::Payload(writer.wire(true))).unwrap();
            if work.await.is_ok() {
                stale.push(writer);
            }
            assert_eq!(stored(db, 3), Some(body(3, 1)));
            assert!(stored(db, 4).is_none());
            assert_eq!(count(sql, "engagement_refresh_v1"), 0);
            assert_eq!(count(sql, "message_repairs_v1"), 0);
        })
        .await;
    }
    assert!(
        stale.is_empty(),
        "success after cache replacement: {stale:?}"
    );
}

#[tokio::test]
async fn poll_commit_rechecks_waiter_and_authority_under_sqlite_contention() {
    for writer in [Vote, Close] {
        for cancel in [true, false] {
            run(async |c, _, _, db, sql, calls| {
                writer.seed(db);
                let socket = c.session_generation().unwrap();
                let mut work = Box::pin(writer.send(c));
                let (_, tx) = writer.held(calls, &mut work).await;
                sql.execute_batch("BEGIN IMMEDIATE").unwrap();
                tx.send(Outcome::Payload(field(
                    1,
                    writer.receipt(true).encode_to_vec(),
                )))
                .unwrap();
                while c.checkpoint_save.try_lock().is_ok()
                    || db.try_capture_live_message_scope(USER).unwrap().is_some()
                {
                    assert!(futures_util::poll!(&mut work).is_pending());
                    tokio::task::yield_now().await;
                }
                if cancel {
                    drop(work);
                    sql.execute_batch("ROLLBACK").unwrap();
                    drop(c.checkpoint_save.lock().await);
                    drop(socket.engagement_dispatch.write().await);
                } else {
                    c.session_state.denial(socket);
                    sql.execute_batch("ROLLBACK").unwrap();
                    assert!(matches!(work.await, Err(SendError::ScopeChanged)));
                }
                assert!(
                    stored(db, 2) == Some(poll_body(1, false, &[], false)),
                    "{writer:?} cancel={cancel}"
                );
                assert_eq!(count(sql, "engagement_refresh_v1"), 1);
            })
            .await;
        }
    }
}
