//! Hold the SQLite writer after dispatch, then withdraw authority before settlement.
use super::*;
use crate::SendError;
use tinkle_sdk_schema::methods::messagesservice as rpc;

async fn blocked_settlement<T>(
    method: &str,
    slot: &str,
    command: impl AsyncFn(&Client) -> Result<T, SendError>,
    receipt: impl Message,
) {
    enum Interrupt {
        Dropped,
        Retiring,
        Denied,
    }
    use Interrupt::*;
    for interrupt in [Dropped, Retiring, Denied] {
        run(async |client, _, _, db, sql, calls| {
            let socket = client.session_generation().unwrap();
            let mut work = Box::pin(command(client));
            let (request, reply) = tokio::select! {
                _ = &mut work => panic!("{method} completed before dispatch"),
                call = calls.0.recv() => call.unwrap(),
            };
            assert_eq!(request.method, method);
            let retained = || -> (String, String, Vec<u8>) {
                sql.query_row(
                    "SELECT source, uuid, body FROM community_intent_v1 WHERE principal=? AND slot=?",
                    (USER, slot),
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap()
            };
            let original = retained();
            assert!(original.2 == request.payload);
            sql.execute_batch("BEGIN IMMEDIATE").unwrap();
            reply.send(Outcome::Payload(receipt.encode_to_vec())).unwrap();
            // Only Scope::store holds the checkpoint gate during SQLite access;
            // the response decoder also reads this connection before settlement.
            while client.checkpoint_save.try_lock().is_ok()
                || db.try_capture_live_message_scope(USER).unwrap().is_some()
            {
                assert!(futures_util::poll!(&mut work).is_pending());
                tokio::task::yield_now().await;
            }
            assert!(client.session_state.active_on(&socket));
            if matches!(interrupt, Dropped) {
                drop(work);
                sql.execute_batch("ROLLBACK").unwrap();
                // Wait for the detached blocking worker before inspecting its result.
                drop(client.checkpoint_save.lock().await);
            } else {
                if matches!(interrupt, Retiring) {
                    socket.retiring.store(true, std::sync::atomic::Ordering::SeqCst);
                } else {
                    client.session_state.denial(socket);
                }
                sql.execute_batch("ROLLBACK").unwrap();
                assert!(matches!(work.await, Err(SendError::ScopeChanged)));
            }
            assert!(retained() == original);
        })
        .await;
    }
}

#[tokio::test]
async fn create_owned_group_preserves_intent_during_blocked_settlement() {
    blocked_settlement(
        rpc::CREATE_CHAT,
        "group",
        async |client| client.create_owned_group(42, "Team".into(), vec![7]).await,
        p::CreateChatResponse {
            chat: Some(p::Chat {
                chat_id: 91,
                owner_id: 42,
                title: "Team".into(),
                chat_type: p::ChatType::Group as i32,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn start_private_bot_preserves_intent_during_blocked_settlement() {
    blocked_settlement(
        rpc::START_BOT,
        "bot/17",
        async |client| client.start_private_bot(42, 17).await,
        p::StartBotResponse {
            message: Some(p::Message {
                target: Some(p::Target {
                    kind: Some(p::target::Kind::UserId(17)),
                }),
                message_id: 5,
                from_id: 42,
                accept_seq: Some(9),
                message: "/start".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
}
