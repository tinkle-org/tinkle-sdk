use super::*;
use methods::{boostsservice, messagesservice, socialservice};
use syntra_core::proto::{rpc_result::Outcome, RpcError, RpcRequest};
use tinkle_sdk::{publications::Kind, ErrorCode, SendError, TinkleError};
use tokio::sync::{mpsc, oneshot};

#[path = "community_recovery.rs"]
mod community_recovery;
#[path = "history_deletion.rs"]
mod history_deletion;

#[tokio::test]
async fn community_scope_change_late_ack_and_exact_reopen() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("community.sqlite");
    let open = |namespace: &str| {
        let mut source = returning();
        if let TrustSource::Returning { trust, .. } = &mut source {
            trust.scope = namespace.into();
        }
        Client::new_sqlite(
            cfg.clone(),
            source,
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let frames = Arc::new(Mutex::new(Vec::new()));
    let peer = frames.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let barriers = (entered.clone(), release.clone());
    let hosts = tokio::spawn(async move {
        let mut hosts = vec![];
        for namespace in ["first", "other", "first"] {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            security.scope = namespace.as_bytes().to_vec();
            let peer = peer.clone();
            let bars = barriers.clone();
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let peer = peer.clone();
                        let bars = bars.clone();
                        async move {
                            let payload = match req.method.as_str() {
                                methods::accountservice::GET_SESSIONS => vec![],
                                methods::socialservice::SET_POST_LIKE => {
                                    let n = {
                                        let mut rows = peer.lock().unwrap();
                                        rows.push(req.payload.clone());
                                        rows.len()
                                    };
                                    if n == 1 {
                                        bars.0.notify_one();
                                        bars.1.notified().await;
                                    }
                                    vec![]
                                }
                                methods::messagesservice::DELETE_HISTORY => {
                                    let r = p::DeleteHistoryRequest::decode(req.payload.as_slice())
                                        .unwrap();
                                    assert_eq!(
                                        (r.target, r.max_id, r.revoke),
                                        (target(), 0, Some(false))
                                    );
                                    let n = {
                                        let mut rows = peer.lock().unwrap();
                                        rows.push(req.payload);
                                        rows.len()
                                    };
                                    p::DeleteHistoryResponse {
                                        success: true,
                                        operation_id: if n == 4 {
                                            "wrong".into()
                                        } else {
                                            r.operation_id
                                        },
                                        completed: (n != 5).then_some(n != 6),
                                        processed_count: 8,
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                other => panic!("unexpected method {other}"),
                            };
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(payload)),
                                })),
                            }
                        }
                    },
                )
                .await
                .unwrap(),
            );
        }
        hosts
    });
    let first = open("first");
    first.set_principal_user_id(42).await;
    first.connect().await.unwrap();
    let send = first.set_publication_like(42, 17, true);
    tokio::pin!(send);
    tokio::select! { _=entered.notified()=>(), _=&mut send=>panic!("reply arrived early"), _=tokio::time::sleep(std::time::Duration::from_secs(10))=>panic!("no request") }
    assert!(first.set_publication_like(42, 17, false).await.is_err());
    first.set_principal_user_id(71).await;
    release.notify_one();
    assert!(send.await.is_err());
    first.close().await;
    let other = open("other");
    other.set_principal_user_id(42).await;
    other.connect().await.unwrap();
    other.set_publication_like(42, 17, true).await.unwrap();
    other.close().await;
    let back = open("first");
    back.set_principal_user_id(42).await;
    back.connect().await.unwrap();
    let _hosts = hosts.await.unwrap();
    assert!(back.set_publication_like(71, 17, true).await.is_err());
    assert!(matches!(
        back.set_publication_like(42, 17, false).await,
        Err(tinkle_sdk::SendError::Conflict)
    ));
    assert_eq!(frames.lock().unwrap().len(), 2);
    back.set_publication_like(42, 17, true).await.unwrap();
    let history = || back.delete_own_history(42, target().unwrap());
    assert!(history().await.is_err());
    assert!(matches!(
        history().await,
        Err(tinkle_sdk::SendError::Conflict)
    )); // Missing completed is not a receipt.
    assert_eq!(history().await.unwrap(), Some(8));
    assert_eq!(history().await.unwrap(), None);
    let rows = frames.lock().unwrap();
    assert_eq!(rows.len(), 7);
    assert_ne!(rows[0], rows[1]);
    assert_eq!(rows[0], rows[2]);
    assert_eq!(rows[3], rows[4]);
    assert_eq!(rows[4], rows[5]);
    assert_eq!(rows[5], rows[6]);
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connect(
    listener: &tokio::net::TcpListener,
    path: &std::path::Path,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    connect_with_enrollment(listener, path, returning(), Arc::new(Keys)).await
}

async fn connect_with_enrollment(
    listener: &tokio::net::TcpListener,
    path: &std::path::Path,
    source: TrustSource,
    keys: Arc<dyn secure_channel::KeyStore>,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        source,
        Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client.set_principal_user_id(42).await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(keys);
    let (tx, calls) = mpsc::channel(4);
    let (connected, host) = tokio::join!(client.connect(), async {
        let stream = listener.accept().await.unwrap().0;
        support::accept_with_security(stream, security, move |req, _| {
            let tx = tx.clone();
            async move {
                let outcome = if req.method == methods::accountservice::GET_SESSIONS {
                    Outcome::Payload(vec![])
                } else {
                    let (reply, wait) = oneshot::channel();
                    assert!(tx.send((req, reply)).await.is_ok());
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
    connected.unwrap();
    (client, host, calls)
}

// Hold the first reply until an independent reader sees the exact intent on disk.
async fn exercise<Req: Message, Resp: Message, T>(
    method: &str,
    command: impl AsyncFn(&Client, i64) -> Result<T, SendError>,
    expected: impl FnOnce(String, &[u8]) -> Req,
    while_pending: impl AsyncFnOnce(&Client),
    invalid: Vec<Resp>,
    confirmed: Resp,
) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("community.sqlite");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, host, mut calls) = connect(&listener, &path).await;
        let sql = rusqlite::Connection::open(&path).unwrap();
        let count = || {
            sql.query_row("SELECT count(*) FROM community_intent_v1", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        };
        let pending = || {
            assert_eq!(count(), 1, "{method}");
            sql.query_row(
                "SELECT uuid,body FROM community_intent_v1 WHERE principal='user:42'",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?)),
            )
            .unwrap()
        };
        assert!(matches!(
            command(&client, 71).await,
            Err(SendError::Rpc(TinkleError::SignedOut))
        ));
        assert_eq!(count(), 0);
        assert!(calls.is_empty());
        let (result, original) = tokio::join!(command(&client, 42), async {
            if method == boostsservice::APPLY_BOOSTS {
                boost_recovery::preflight(&mut calls).await;
            }
            let (req, reply) = calls.recv().await.unwrap();
            assert_eq!(req.method, method);
            let original = pending();
            assert!(tinkle_sdk_schema::sync::session_id(&original.0));
            assert!(
                req.payload == original.1,
                "{method}: not the retained bytes"
            );
            let request = expected(original.0.clone(), &req.payload);
            assert!(req.payload == request.encode_to_vec(), "{method}");
            assert!(matches!(command(&client, 42).await, Err(SendError::Busy)));
            assert!(calls.is_empty(), "{method}: duplicate in flight");
            reply
                .send(Outcome::Error(RpcError {
                    code: ErrorCode::PermissionDenied as i32,
                    message: String::new(),
                }))
                .unwrap();
            original
        });
        assert!(
            matches!(result, Err(SendError::Rpc(e)) if e.code() == ErrorCode::PermissionDenied)
        );
        assert!(pending() == original);
        client.close().await;
        host.close().await;
        assert!(calls.is_empty());
        drop(client);

        let (client, host, mut calls) = connect(&listener, &path).await;
        while_pending(&client).await;
        client.account().get_sessions().await.unwrap();
        assert!(calls.is_empty(), "{method}: replay before explicit retry");
        assert!(pending() == original);
        let retry = async |calls: &mut Calls, bytes: Vec<u8>| {
            let (result, ()) = tokio::join!(command(&client, 42), async {
                let (req, reply) = calls.recv().await.unwrap();
                assert_eq!(req.method, method);
                assert!(req.payload == original.1, "{method}: retry bytes changed");
                assert!(reply.send(Outcome::Payload(bytes)).is_ok());
            });
            assert!(calls.is_empty());
            result
        };
        assert!(matches!(
            retry(&mut calls, vec![0xff]).await,
            Err(SendError::Rpc(TinkleError::Codec(_)))
        ));
        assert!(pending() == original);
        for response in invalid {
            let outcome = retry(&mut calls, response.encode_to_vec()).await;
            if matches!(
                method,
                messagesservice::CREATE_CHAT
                    | messagesservice::START_BOT
                    | socialservice::SAVE_DAILY_AS_POST
                    | boostsservice::APPLY_BOOSTS
            ) {
                assert!(matches!(
                    outcome,
                    Err(SendError::Rpc(TinkleError::Codec(_)))
                ));
            } else {
                assert!(matches!(outcome, Err(SendError::Conflict)));
            }
            assert!(pending() == original);
        }
        let value = retry(&mut calls, confirmed.encode_to_vec()).await.unwrap();
        assert_eq!(count(), 0, "{method}: confirmed slot still pending");
        client.close().await;
        host.close().await;
        assert!(calls.is_empty());
        value
    })
    .await
    .unwrap_or_else(|_| panic!("{method}: timed out"))
}

#[tokio::test]
async fn community_create_group_checks_owner_and_missing_members() {
    let receipt = |owner_id, missing: &[i64]| p::CreateChatResponse {
        chat: Some(p::Chat {
            chat_id: 91,
            owner_id,
            title: "Team".into(),
            chat_type: p::ChatType::Group as i32,
            ..Default::default()
        }),
        missing: missing
            .iter()
            .map(|&user_id| p::MissingInvitee {
                user_id,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let group = exercise(
        messagesservice::CREATE_CHAT,
        async |c, owner| {
            c.create_owned_group(owner, " Team ".into(), vec![9, 7, 8])
                .await
        },
        |_, bytes| {
            let operation_id = p::CreateChatRequest::decode(bytes).unwrap().operation_id;
            assert!(operation_id > 0);
            p::CreateChatRequest {
                title: "Team".into(),
                user_ids: vec![7, 8, 9],
                ttl_period: None,
                operation_id,
            }
        },
        async |c| {
            for title in ["  ".into(), "x".repeat(1025)] {
                assert!(matches!(
                    c.create_owned_group(42, title, vec![7]).await,
                    Err(SendError::InvalidRequest)
                ));
            }
            for ids in [vec![42], vec![7, 7], vec![]] {
                assert!(matches!(
                    c.create_owned_group(42, "Team".into(), ids).await,
                    Err(SendError::InvalidRequest)
                ));
            }
            assert!(matches!(
                c.create_owned_group(42, "Other".into(), vec![7, 8, 9])
                    .await,
                Err(SendError::Conflict)
            ));
        },
        {
            let mut unrelated = receipt(42, &[]);
            unrelated.chat.as_mut().unwrap().title = "Other".into();
            vec![
                unrelated,
                receipt(71, &[]),
                receipt(42, &[10]),
                receipt(42, &[7, 7]),
            ]
        },
        receipt(42, &[9, 7]),
    )
    .await;
    assert_eq!(group, (91, "Team".into(), vec![7, 9]));
}

#[tokio::test]
async fn community_start_bot_requires_private_message() {
    let bot = Some(p::Target {
        kind: Some(p::target::Kind::UserId(17)),
    });
    let receipt = |target, message_id| p::StartBotResponse {
        message: Some(p::Message {
            target,
            message_id,
            from_id: 42,
            accept_seq: Some(9),
            message: "/start".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut invalid = vec![Default::default(), receipt(target(), 5), receipt(bot, 0)];
    for field in 0..10 {
        let mut response = receipt(bot, 5);
        let message = response.message.as_mut().unwrap();
        match field {
            0 => message.from_id = 17,
            1 => message.accept_seq = None,
            2 => message.accept_seq = Some(0),
            3 => message.scheduled_state = p::MessageScheduledState::Pending as i32,
            4 => message.schedule_date = Some(1),
            5 => message.call_summary = Some(Default::default()),
            6 => message.message = "/start other".into(),
            7 => message.media = Some(Default::default()),
            8 => message.body_revision = Some(0),
            _ => message.album_id = Some(1),
        }
        invalid.push(response);
    }
    exercise(
        messagesservice::START_BOT,
        async |c, owner| c.start_private_bot(owner, 17).await,
        |_, bytes| {
            let idempotency_key = p::StartBotRequest::decode(bytes).unwrap().idempotency_key;
            assert!(idempotency_key > 0);
            p::StartBotRequest {
                bot,
                target: bot,
                start_param: String::new(),
                idempotency_key,
            }
        },
        async |c| {
            assert!(matches!(
                c.start_private_bot(42, 0).await,
                Err(SendError::InvalidRequest)
            ));
            assert!(matches!(
                c.start_private_bot(42, 42).await,
                Err(SendError::InvalidRequest)
            ));
        },
        invalid,
        receipt(bot, 5),
    )
    .await;
}

#[tokio::test]
async fn uncached_reaction_reopens_without_replay() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for replace in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("reaction.sqlite");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (client, host, mut calls) = connect(&listener, &path).await;
            let mut work = Box::pin(client.set_message_reaction(42, target().unwrap(), 17, None, false));
            let (req, reply) = tokio::select! {
                result = &mut work => panic!("early result: {result:?}"),
                call = calls.recv() => call.unwrap(),
            };
            assert_eq!(req.method, messagesservice::SEND_REACTION);
            let response = p::SendReactionResponse {
                message: Some(p::Message {
                    target: target(),
                    message_id: 17,
                    from_id: 19,
                    accept_seq: Some(3),
                    body_revision: Some(2),
                    reactions: Some(p::MessageReactions {
                        message_id: 17,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let late = Outcome::Payload(response.encode_to_vec());
            if replace {
                client.replace_trust_source(returning()).await.unwrap();
                client.set_principal_user_id(42).await;
                let _ = reply.send(late);
                assert!(work.await.is_err());
            } else {
                drop(work);
                assert!(reply.send(late).is_ok());
                client.account().get_sessions().await.unwrap();
            }
            client.close().await;
            host.close().await;
            assert!(calls.is_empty());
            drop(client);

            let (client, host, calls) = connect(&listener, &path).await;
            client.account().get_sessions().await.unwrap();
            let sql = rusqlite::Connection::open(&path).unwrap();
            let frozen: Vec<u8> = sql.query_row(
                "SELECT body FROM community_intent_v1 WHERE principal='user:42' AND slot='reaction/target:room:42/17'",
                [], |r| r.get(0),
            ).unwrap();
            assert!(frozen == req.payload);
            let jobs: i64 = sql.query_row(
                "SELECT count(*) FROM engagement_refresh_v1 WHERE principal='user:42' AND target='target:room:42' AND message_id=17",
                [], |r| r.get(0),
            ).unwrap();
            assert_eq!(jobs, 1);
            assert!(matches!(
                client.set_message_reaction(42, target().unwrap(), 17, Some("⭐".into()), false).await,
                Err(SendError::Conflict)
            ));
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn community_reaction_set_and_remove_require_matching_message() {
    let receipt = |target, message_id, reactions| p::SendReactionResponse {
        message: Some(p::Message {
            target,
            message_id,
            from_id: 19,
            accept_seq: Some(3),
            body_revision: Some(2),
            reactions,
            ..Default::default()
        }),
        ..Default::default()
    };
    for (emoji, recent) in [(Some("⭐"), true), (None, false)] {
        let summary = |chosen| p::MessageReactions {
            message_id: 17,
            results: vec![p::ReactionCount {
                reaction: Some(p::Reaction {
                    emoticon: "⭐".into(),
                    ..Default::default()
                }),
                count: 2,
                chosen,
            }],
            ..Default::default()
        };
        let chosen = emoji.is_some();
        let mut wrong_id = summary(chosen);
        wrong_id.message_id = 18;
        let mut duplicate = summary(chosen);
        duplicate.results.push(duplicate.results[0].clone());
        let mut empty_count = summary(chosen);
        empty_count.results[0].count = 0;
        let mut invalid = vec![
            receipt(None, 17, Some(summary(chosen))),
            receipt(target(), 18, Some(summary(chosen))),
            receipt(target(), 17, None),
            receipt(target(), 17, Some(summary(!chosen))),
            receipt(target(), 17, Some(wrong_id)),
            receipt(target(), 17, Some(duplicate)),
            receipt(target(), 17, Some(empty_count)),
        ];
        if chosen {
            let mut custom = summary(true);
            let reaction = custom.results[0].reaction.as_mut().unwrap();
            reaction.custom_emoji_id = 9;
            reaction.asset_version = Some(1);
            invalid.push(receipt(target(), 17, Some(custom.clone())));
            custom.results.extend(summary(true).results);
            invalid.push(receipt(target(), 17, Some(custom)));
        }
        exercise(
            messagesservice::SEND_REACTION,
            async |c, owner| {
                c.set_message_reaction(
                    owner,
                    target().unwrap(),
                    17,
                    emoji.map(String::from),
                    recent,
                )
                .await
            },
            |operation_id, _| p::SendReactionRequest {
                target: target(),
                message_id: 17,
                reactions: if recent {
                    vec![p::Reaction {
                        emoticon: "⭐".into(),
                        ..Default::default()
                    }]
                } else {
                    vec![]
                },
                animate: None,
                save_to_recents: recent.then_some(true),
                operation_id,
            },
            async |c| {
                let react = |emoji, recent| {
                    c.set_message_reaction(42, target().unwrap(), 17, emoji, recent)
                };
                for choice in [None, Some(String::new()), Some("x".repeat(65))] {
                    assert!(matches!(
                        react(choice, true).await,
                        Err(SendError::InvalidRequest)
                    ));
                }
                assert!(matches!(
                    react(Some("👍".into()), false).await,
                    Err(SendError::Conflict)
                ));
            },
            invalid,
            receipt(target(), 17, Some(summary(chosen))),
        )
        .await;
    }
}

#[tokio::test]
async fn community_boost_release_and_assignment_check_both_revisions() {
    use p::{apply_boosts_request::Assignment, room_query_target::Room};
    let room = |room| Assignment::Target(p::RoomQueryTarget { room: Some(room) });
    let release = Assignment::Release(());
    let receipt = |accepted_revision, current: Option<u64>| p::ApplyBoostsResponse {
        accepted_revision,
        my_boosts: current.map(|revision| p::MyBoosts {
            revision,
            slot: None,
        }),
        updates: vec![],
        #[cfg(tinkle_boost_rejection)]
        stale_first_execution: None,
    };
    for assignment in [release, room(Room::ChatId(17)), room(Room::ChannelId(17))] {
        exercise(
            boostsservice::APPLY_BOOSTS,
            async |c, owner| c.change_boost_assignment(owner, 8, assignment).await,
            |request_id, _| p::ApplyBoostsRequest {
                request_id,
                expected_revision: 8,
                assignment: Some(assignment),
            },
            async |c| {
                for (rev, selection) in [(0, release), (8, room(Room::ChatId(0)))] {
                    assert!(matches!(
                        c.change_boost_assignment(42, rev, selection).await,
                        Err(SendError::InvalidRequest)
                    ));
                }
                assert!(matches!(
                    c.change_boost_assignment(42, 8, room(Room::ChannelId(19)))
                        .await,
                    Err(SendError::Conflict)
                ));
            },
            vec![
                receipt(7, Some(9)),
                receipt(9, None),
                receipt(9, Some(8)),
                receipt(8, Some(8)),
            ],
            if assignment == room(Room::ChatId(17)) {
                p::ApplyBoostsResponse {
                    accepted_revision: 8,
                    my_boosts: Some(p::MyBoosts {
                        revision: 8,
                        slot: Some(p::BoostSlot {
                            target: Some(p::RoomQueryTarget {
                                room: Some(Room::ChatId(17)),
                            }),
                            expires_at: 4_102_444_800,
                        }),
                    }),
                    updates: vec![],
                    #[cfg(tinkle_boost_rejection)]
                    stale_first_execution: None,
                }
            } else {
                receipt(9, Some(10))
            },
        )
        .await;
    }
}

mod boost_recovery {
    use super::*;
    use p::{apply_boosts_request::Assignment, room_query_target::Room};

    mod rejection {
        include!("boost_rejection.rs");
    }

    mod peer {
        include!("boost_peer.rs");
    }

    const GROUP: p::RoomQueryTarget = p::RoomQueryTarget {
        room: Some(Room::ChatId(17)),
    };
    const CHANNEL: p::RoomQueryTarget = p::RoomQueryTarget {
        room: Some(Room::ChannelId(17)),
    };

    fn assigned(revision: u64, target: p::RoomQueryTarget) -> p::MyBoosts {
        p::MyBoosts {
            revision,
            slot: Some(p::BoostSlot {
                target: Some(target),
                expires_at: 4_102_444_800,
            }),
        }
    }

    fn receipt(current: p::MyBoosts) -> Outcome {
        Outcome::Payload(
            p::ApplyBoostsResponse {
                accepted_revision: 9,
                my_boosts: Some(current),
                updates: vec![],
                #[cfg(tinkle_boost_rejection)]
                stale_first_execution: None,
            }
            .encode_to_vec(),
        )
    }

    fn refusal(code: ErrorCode) -> Outcome {
        Outcome::Error(RpcError {
            code: code as i32,
            message: "private diagnostic".into(),
        })
    }

    async fn respond(calls: &mut Calls, method: &str, bytes: &[u8], outcome: Outcome) {
        let (request, reply) =
            tokio::time::timeout(std::time::Duration::from_secs(5), calls.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(request.method, method);
        assert!(request.payload == bytes);
        reply.send(outcome).unwrap();
    }

    pub(super) async fn preflight(calls: &mut Calls) {
        let before = p::GetMyBoostsResponse {
            my_boosts: Some(assigned(8, GROUP)),
        };
        respond(
            calls,
            boostsservice::GET_MY_BOOSTS,
            &[],
            Outcome::Payload(before.encode_to_vec()),
        )
        .await;
    }

    #[tokio::test]
    async fn stale_or_ineligible_preflight_creates_no_key_or_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boost.sqlite");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, host, mut calls) = connect(&listener, &path).await;
        for inventory in [
            assigned(9, GROUP),
            p::MyBoosts {
                revision: 8,
                slot: None,
            },
        ] {
            let before = p::GetMyBoostsResponse {
                my_boosts: Some(inventory),
            };
            let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(6), async {
                tokio::join!(
                    client.change_boost_assignment(42, 8, Assignment::Release(())),
                    respond(
                        &mut calls,
                        boostsservice::GET_MY_BOOSTS,
                        &[],
                        Outcome::Payload(before.encode_to_vec())
                    )
                )
            })
            .await
            .unwrap();
            assert!(matches!(result, Err(SendError::Conflict)));
            assert!(calls.is_empty());
            let sql = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(
                sql.query_row("SELECT count(*) FROM community_intent_v1", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        client.close().await;
        host.close().await;
    }

    // Explicit caller read, not a status lookup by operation UUID.
    async fn inventory(client: &Client, calls: &mut Calls, current: p::MyBoosts) -> p::MyBoosts {
        let response = p::GetMyBoostsResponse {
            my_boosts: Some(current),
        };
        let boosts = client.boosts();
        let (read, ()) = tokio::join!(
            boosts.get_my_boosts(p::GetMyBoostsRequest {}),
            respond(
                calls,
                boostsservice::GET_MY_BOOSTS,
                &[],
                Outcome::Payload(response.encode_to_vec())
            )
        );
        let inventory = read.unwrap().my_boosts.unwrap();
        assert_eq!(inventory, current);
        inventory
    }

    #[tokio::test]
    async fn lost_move_keeps_exact_intent_despite_matching_inventory_conflict_and_expiry() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("boost.sqlite");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (client, host, mut calls) = connect(&listener, &path).await;
            let before = inventory(&client, &mut calls, assigned(8, GROUP)).await;
            let command = async |c: &Client| {
                c.change_boost_assignment(42, before.revision, Assignment::Target(CHANNEL))
                    .await
            };
            let sql = rusqlite::Connection::open(&path).unwrap();
            let pending = || -> (String, Vec<u8>) {
                sql.query_row(
                    "SELECT uuid,body FROM community_intent_v1 WHERE principal='user:42' AND slot='boost'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap()
            };
            let (lost, original) = tokio::join!(command(&client), async {
                preflight(&mut calls).await;
                let (req, _withheld) = calls.recv().await.unwrap();
                assert_eq!(req.method, boostsservice::APPLY_BOOSTS);
                assert_eq!(sql.query_row("SELECT channel,room FROM boost_origin_v1", [], |r| Ok((r.get::<_,bool>(0)?,r.get::<_,i64>(1)?))).unwrap(), (false,17));
                let original = pending();
                assert!(tinkle_sdk_schema::sync::session_id(&original.0));
                assert!(req.payload == original.1);
                let expected = p::ApplyBoostsRequest {
                    request_id: original.0.clone(),
                    expected_revision: 8,
                    assignment: Some(Assignment::Target(CHANNEL)),
                };
                assert!(req.payload == expected.encode_to_vec());
                host.close().await;
                original
            });
            assert!(matches!(lost, Err(SendError::Rpc(e)) if e.is_unknown_outcome()));
            client.close().await;
            drop(client);
            assert!(calls.is_empty());

            let (client, host, mut calls) = connect(&listener, &path).await;
            client.account().get_sessions().await.unwrap();
            assert!(calls.is_empty());
            let matching = inventory(&client, &mut calls, assigned(9, CHANNEL)).await;
            assert!(pending() == original);
            // An acceptance at the original revision claims this move was a no-op.
            // The retained origin disproves it, even with a later matching inventory.
            let unchanged = p::ApplyBoostsResponse {
                accepted_revision: 8, my_boosts: Some(matching), updates: vec![],
                #[cfg(tinkle_boost_rejection)]
                stale_first_execution: None,
            };
            let (result, ()) = tokio::join!(
                command(&client),
                respond(&mut calls, boostsservice::APPLY_BOOSTS, &original.1, Outcome::Payload(unchanged.encode_to_vec()))
            );
            assert!(matches!(result, Err(SendError::Conflict)));
            assert!(pending() == original);
            for code in [ErrorCode::Aborted, ErrorCode::FailedPrecondition, ErrorCode::AlreadyExists] {
                let (result, ()) = tokio::join!(
                    command(&client),
                    respond(&mut calls, boostsservice::APPLY_BOOSTS, &original.1, refusal(code))
                );
                assert!(matches!(result, Err(SendError::Rpc(e)) if e.code() == code));
                assert!(pending() == original);
            }
            for (revision, assignment) in [
                (matching.revision, Assignment::Target(CHANNEL)),
                (8, Assignment::Target(GROUP)),
                (8, Assignment::Release(())),
            ] {
                assert!(matches!(
                    client.change_boost_assignment(42, revision, assignment).await,
                    Err(SendError::Conflict)
                ));
            }
            assert!(calls.is_empty());
            let mut expired = matching;
            expired.revision = u64::MAX;
            expired.slot.as_mut().unwrap().expires_at = 1;
            let (result, ()) = tokio::join!(
                command(&client),
                respond(&mut calls, boostsservice::APPLY_BOOSTS, &original.1, receipt(expired))
            );
            assert!(matches!(result, Err(SendError::Rpc(TinkleError::Sync(_)))));
            let absent = inventory(&client, &mut calls, p::MyBoosts { revision: 10, slot: None }).await;
            let floor: [u8; 8] = sql.query_row("SELECT floor FROM boost_inventory_v1 WHERE principal='user:42'",
                [], |r| r.get(0)).unwrap();
            assert!(u64::from_be_bytes(floor) <= absent.revision);
            assert!(pending() == original);
            // Only the original acceptance, now accompanied by no slot, settles the move.
            let (confirmed, ()) = tokio::join!(
                command(&client),
                respond(&mut calls, boostsservice::APPLY_BOOSTS, &original.1, receipt(absent))
            );
            confirmed.unwrap();
            let count: i64 = sql
                .query_row("SELECT count(*) FROM community_intent_v1", [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 0);
            assert_eq!(sql.query_row("SELECT count(*) FROM boost_repair_v1 WHERE room=17 AND uuid=?", [&original.0], |r| r.get::<_, i64>(0)).unwrap(), 2);
            assert_eq!(sql.query_row("SELECT count(*) FROM boost_origin_v1", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn managed_move_fences_old_status_and_requires_independent_room_reads() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let dir = tempfile::tempdir().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (client, host, mut calls) =
                connect(&listener, &dir.path().join("boost.sqlite")).await;
            let before = inventory(&client, &mut calls, assigned(8, GROUP)).await;
            let old = before.slot.unwrap().target.unwrap();
            let boosts = client.boosts();
            let request = |room| p::GetBoostStatusRequest { target: Some(room) };
            let mut prior = Box::pin(boosts.get_boost_status(request(old)));
            let (sent, held) = tokio::select! {
                result = &mut prior => panic!("early room result: {result:?}"),
                call = calls.recv() => call.unwrap(),
            };
            assert_eq!(sent.method, boostsservice::GET_BOOST_STATUS);
            assert_eq!(sent.payload, request(old).encode_to_vec());
            let current = assigned(9, CHANNEL);
            let (result, ()) = tokio::join!(
                client.change_boost_assignment(42, before.revision, Assignment::Target(CHANNEL)),
                async {
                    preflight(&mut calls).await;
                    let (req, reply) = calls.recv().await.unwrap();
                    assert_eq!(req.method, boostsservice::APPLY_BOOSTS);
                    reply.send(receipt(current)).unwrap();
                }
            );
            result.unwrap();
            let status = p::GetBoostStatusResponse {
                revision: 2,
                active_boost_count: 1,
                shared_pin_limit: 7,
            };
            held.send(Outcome::Payload(status.encode_to_vec())).unwrap();
            assert!(matches!(prior.await, Err(TinkleError::Sync(_))));
            let after = inventory(&client, &mut calls, current).await;
            let new = after.slot.unwrap().target.unwrap();
            // A hidden source doesn't hide the destination. Conversely, even
            // the assigned destination can deny a later aggregate read.
            for (room, denial) in [
                (old, Some(ErrorCode::NotFound)),
                (new, None),
                (new, Some(ErrorCode::NotFound)),
                (old, None),
                (new, Some(ErrorCode::PermissionDenied)),
            ] {
                let req = request(room);
                let bytes = req.encode_to_vec();
                let outcome =
                    denial.map_or_else(|| Outcome::Payload(status.encode_to_vec()), refusal);
                let (read, ()) = tokio::join!(
                    boosts.get_boost_status(req),
                    respond(&mut calls, boostsservice::GET_BOOST_STATUS, &bytes, outcome)
                );
                if let Some(code) = denial {
                    let error = read.unwrap_err();
                    assert_eq!(error.code(), code);
                    assert!(!error.to_string().contains("private diagnostic"));
                } else {
                    assert_eq!(read.unwrap(), status);
                }
            }
            // PermissionDenied withdraws this generation's authorization knowledge.
            assert!(boosts.get_boost_status(request(old)).await.is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn community_edit_daily_and_post_preserve_caption_and_audience() {
    let selected = |user_ids| p::SocialAudience {
        mode: p::SocialAudienceMode::Selected as i32,
        user_ids,
    };
    let check = async |c: &Client, kind| {
        let edit = |text, audience| c.edit_owned_publication(42, kind, 17, text, audience);
        assert!(matches!(
            edit(None, None).await,
            Err(SendError::InvalidRequest)
        ));
        assert!(matches!(
            edit(None, Some(selected(vec![42]))).await,
            Err(SendError::InvalidRequest)
        ));
        assert!(matches!(
            edit(Some("x".repeat(65536)), None).await,
            Err(SendError::InvalidRequest)
        ));
        assert!(matches!(
            edit(Some("changed".into()), None).await,
            Err(SendError::Conflict)
        ));
    };
    exercise(
        socialservice::EDIT_DAILY,
        async |c, owner| {
            c.edit_owned_publication(owner, Kind::Daily, 17, None, Some(selected(vec![9, 7])))
                .await
        },
        |request_id, _| p::EditDailyRequest {
            request_id,
            daily_id: 17,
            caption: None,
            audience: Some(selected(vec![7, 9])),
        },
        async |c| check(c, Kind::Daily).await,
        vec![],
        p::EditDailyResponse::default(),
    )
    .await;
    exercise(
        socialservice::EDIT_POST,
        async |c, owner| {
            c.edit_owned_publication(owner, Kind::Post, 17, Some("edited".into()), None)
                .await
        },
        |request_id, _| p::EditPostRequest {
            request_id,
            post_id: 17,
            caption: Some(p::SocialCaption {
                text: "edited".into(),
                ..Default::default()
            }),
            audience: None,
        },
        async |c| check(c, Kind::Post).await,
        vec![],
        p::EditPostResponse::default(),
    )
    .await;
}

#[tokio::test]
async fn community_delete_daily_and_post_require_decoded_success() {
    let invalid = async |c: &Client, kind| {
        assert!(matches!(
            c.delete_owned_publication(42, kind, 0).await,
            Err(SendError::InvalidRequest)
        ));
    };
    exercise(
        socialservice::DELETE_DAILY,
        async |c, owner| c.delete_owned_publication(owner, Kind::Daily, 17).await,
        |request_id, _| p::DeleteDailyRequest {
            request_id,
            daily_id: 17,
        },
        async |c| invalid(c, Kind::Daily).await,
        vec![],
        p::DeleteDailyResponse::default(),
    )
    .await;
    exercise(
        socialservice::DELETE_POST,
        async |c, owner| c.delete_owned_publication(owner, Kind::Post, 17).await,
        |request_id, _| p::DeletePostRequest {
            request_id,
            post_id: 17,
        },
        async |c| invalid(c, Kind::Post).await,
        vec![],
        p::DeletePostResponse::default(),
    )
    .await;
}

#[tokio::test]
async fn community_save_daily_as_post_requires_positive_receipt() {
    let receipt = |post_id| p::SaveDailyAsPostResponse {
        post_id,
        updates: vec![],
    };
    let post = exercise(
        socialservice::SAVE_DAILY_AS_POST,
        async |c, owner| c.save_owned_daily(owner, 17).await,
        |request_id, _| p::SaveDailyAsPostRequest {
            request_id,
            daily_id: 17,
            post_audience: None,
        },
        async |c| {
            assert!(matches!(
                c.save_owned_daily(42, 0).await,
                Err(SendError::InvalidRequest)
            ));
        },
        vec![receipt(0), receipt(-1)],
        receipt(81),
    )
    .await;
    assert_eq!(post, 81);
}

#[tokio::test]
async fn community_mark_daily_seen_requires_decoded_success() {
    exercise(
        socialservice::MARK_DAILY_SEEN,
        async |c, owner| c.mark_viewed_daily(owner, 17).await,
        |request_id, _| p::MarkDailySeenRequest {
            request_id,
            daily_id: 17,
        },
        async |c| {
            assert!(matches!(
                c.mark_viewed_daily(42, 0).await,
                Err(SendError::InvalidRequest)
            ));
        },
        vec![],
        p::MarkDailySeenResponse::default(),
    )
    .await;
}
