use super::*;

async fn recover<T>(
    method: &str,
    slot: &str,
    command: impl AsyncFn(&Client, i64) -> Result<T, SendError>,
    numeric_key: impl Fn(&[u8]) -> i64,
    receipt: impl Message,
) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("community.sqlite");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let read_intent = || -> (String, String, Vec<u8>) {
            let db = rusqlite::Connection::open(&path).unwrap();
            db.query_row(
                "SELECT source, uuid, body FROM community_intent_v1
                 WHERE principal='user:42' AND slot=?",
                [slot],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
        };

        let (client, host, mut calls) = connect(&listener, &path).await;
        let (lost, original) = tokio::join!(command(&client, 42), async {
            let (request, _withheld) = calls.recv().await.unwrap();
            assert_eq!(request.method, method);
            let pending = read_intent();
            assert!(!pending.0.is_empty());
            assert!(tinkle_sdk_schema::sync::session_id(&pending.1));
            assert!(request.payload == pending.2, "dispatch differs from SQLite");
            host.close().await;
            pending
        });
        client.close().await;
        drop(client);
        assert!(matches!(lost, Err(SendError::Rpc(e)) if e.is_unknown_outcome()));
        assert!(calls.is_empty());
        assert!(read_intent() == original);
        let key = numeric_key(&original.2);
        assert!(key > 0);

        enum Settlement {
            Replaced,
            WriteFailed,
            Confirmed,
        }
        use Settlement::*;
        for settlement in [Replaced, WriteFailed, Confirmed] {
            let (client, host, mut calls) = connect(&listener, &path).await;
            assert!(matches!(
                command(&client, 71).await,
                Err(SendError::Rpc(TinkleError::SignedOut))
            ));
            client.account().get_sessions().await.unwrap();
            assert!(
                calls.is_empty(),
                "unexpected dispatch before explicit retry"
            );
            assert!(read_intent() == original);

            let db = rusqlite::Connection::open(&path).unwrap();
            let (result, ()) = tokio::join!(command(&client, 42), async {
                let (request, reply) = calls.recv().await.unwrap();
                assert_eq!(request.method, method);
                assert_eq!(numeric_key(&request.payload), key);
                assert!(request.payload == original.2, "retry changed request bytes");
                assert!(read_intent() == original);
                let response = Outcome::Payload(receipt.encode_to_vec());
                if matches!(settlement, Replaced) {
                    client.replace_trust_source(returning()).await.unwrap();
                    client.set_principal_user_id(42).await;
                    // The retired socket may already have abandoned its reply.
                    let _ = reply.send(response);
                } else {
                    if matches!(settlement, WriteFailed) {
                        db.execute_batch(
                            "CREATE TRIGGER reject_finish AFTER DELETE ON community_intent_v1
                             BEGIN SELECT RAISE(ABORT,'interrupted settlement'); END;",
                        )
                        .unwrap();
                    }
                    assert!(reply.send(response).is_ok());
                }
            });
            client.close().await;
            host.close().await;
            drop(client);
            assert!(calls.is_empty(), "unexpected extra dispatch");
            match settlement {
                Replaced => assert!(result.is_err(), "retired caller delivered success"),
                WriteFailed => {
                    assert!(matches!(result, Err(SendError::Storage)));
                    db.execute_batch("DROP TRIGGER reject_finish").unwrap();
                }
                Confirmed => {
                    let count: i64 = db
                        .query_row("SELECT count(*) FROM community_intent_v1", [], |r| r.get(0))
                        .unwrap();
                    assert_eq!(count, 0);
                    return result.unwrap();
                }
            }
            assert!(read_intent() == original);
        }
        unreachable!()
    })
    .await
    .unwrap_or_else(|_| panic!("{method}: recovery timed out"))
}

#[tokio::test]
async fn create_owned_group_retries_original_operation_only_on_explicit_request() {
    let group = recover(
        messagesservice::CREATE_CHAT,
        "group",
        async |client, owner| {
            client
                .create_owned_group(owner, "Team".into(), vec![9, 7])
                .await
        },
        |bytes| {
            let request = p::CreateChatRequest::decode(bytes).unwrap();
            assert_eq!(request.title, "Team");
            assert_eq!(request.user_ids, [7, 9]);
            assert_eq!(request.ttl_period, None);
            request.operation_id
        },
        p::CreateChatResponse {
            chat: Some(p::Chat {
                chat_id: 91,
                owner_id: 42,
                title: "Team".into(),
                chat_type: p::ChatType::Group as i32,
                ..Default::default()
            }),
            missing: vec![p::MissingInvitee {
                user_id: 9,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(group, (91, "Team".into(), vec![9]));
}

#[tokio::test]
async fn start_private_bot_retries_original_interaction_only_on_explicit_request() {
    let bot = Some(p::Target {
        kind: Some(p::target::Kind::UserId(17)),
    });
    recover(
        messagesservice::START_BOT,
        "bot/17",
        async |client, owner| client.start_private_bot(owner, 17).await,
        |bytes| {
            let request = p::StartBotRequest::decode(bytes).unwrap();
            assert_eq!(request.bot, bot);
            assert_eq!(request.target, bot);
            assert!(request.start_param.is_empty());
            request.idempotency_key
        },
        p::StartBotResponse {
            message: Some(p::Message {
                target: bot,
                message_id: 5,
                from_id: 42,
                message: "/start".into(),
                accept_seq: Some(9),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
}
