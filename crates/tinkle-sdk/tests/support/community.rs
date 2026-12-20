use super::*;
use methods::{boostsservice, messagesservice, socialservice};
use syntra_core::proto::{rpc_result::Outcome, RpcError, RpcRequest};
use tinkle_sdk::{publications::Kind, ErrorCode, SendError, TinkleError};
use tokio::sync::{mpsc, oneshot};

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
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
    );
    client.set_principal_user_id(42).await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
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
            assert!(matches!(
                retry(&mut calls, response.encode_to_vec()).await,
                Err(SendError::Conflict)
            ));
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
            title: "Created".into(),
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
        vec![receipt(71, &[]), receipt(42, &[10]), receipt(42, &[7, 7])],
        receipt(42, &[9, 7]),
    )
    .await;
    assert_eq!(group, (91, "Created".into(), vec![7, 9]));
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
            ..Default::default()
        }),
        ..Default::default()
    };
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
        },
        vec![Default::default(), receipt(target(), 5), receipt(bot, 0)],
        receipt(bot, 5),
    )
    .await;
}

#[tokio::test]
async fn community_reaction_set_and_remove_require_matching_message() {
    let receipt = |target, message_id| p::SendReactionResponse {
        message: Some(p::Message {
            target,
            message_id,
            ..Default::default()
        }),
        ..Default::default()
    };
    for (emoji, recent) in [(Some("⭐"), true), (None, false)] {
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
            vec![receipt(None, 17), receipt(target(), 18)],
            receipt(target(), 17),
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
            vec![receipt(7, Some(9)), receipt(9, None), receipt(9, Some(8))],
            if assignment == release {
                receipt(8, Some(8))
            } else {
                receipt(9, Some(10))
            },
        )
        .await;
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
