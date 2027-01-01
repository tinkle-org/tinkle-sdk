//! Chat commands against an encrypted Returning peer. Count attempts before admission.
use super::{
    p, returning, support, Client, Input, Keys, Mode, OutgoingRequest, SendError, State, Storage,
    WIRE,
};
use prost::Message as _;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use syntra_core::proto::{
    frame::Body, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult,
};
use tinkle_sdk::{chats::AuthoredLane as Lane, sending::TextOutcome, Chat, ChatId};
use tinkle_sdk_schema::methods::{accountservice, messagesservice as rpc};
use tokio::{net::TcpListener, sync::Notify};

const AUTHOR: i64 = 9_007_199_254_740_993;
const ROOT: i64 = AUTHOR + 2;
const MESSAGE: i64 = ROOT + 2;
const DAILY_ID: i64 = i64::MAX;
const TEXT: &str = " \t二 e\u{301} 😀 \r\n ";
const TARGET: p::Target = p::Target {
    kind: Some(p::target::Kind::UserId(AUTHOR)),
};

#[derive(Clone, Copy, Debug)]
enum Writer {
    Text,
    Reply(Option<i64>),
    Poll,
    Daily,
}

impl Writer {
    fn lane(self) -> Option<Lane> {
        match self {
            Self::Text => None,
            Self::Reply(_) => Some(Lane::Reply),
            Self::Poll => Some(Lane::Poll),
            Self::Daily => Some(Lane::Daily(DAILY_ID)),
        }
    }

    async fn submit(self, chat: &Chat, changed: bool) -> Result<(), SendError> {
        let text = if changed { TEXT.trim() } else { TEXT }.to_owned();
        match self {
            Self::Text => {
                chat.send_text(text).await?;
            }
            Self::Reply(root) => {
                chat.send_authored(Input::Reply {
                    text: TEXT.into(),
                    message_id: MESSAGE,
                    thread_root_id: if changed { Some(ROOT - 1) } else { root },
                })
                .await?;
            }
            Self::Poll => {
                let mut answers = vec![" z ".into(), "二\n".into(), " a".into()];
                if changed {
                    answers.swap(0, 2);
                }
                chat.send_authored(Input::Poll {
                    question: TEXT.into(),
                    answers,
                })
                .await?;
            }
            Self::Daily => {
                chat.send_daily_reply(text, DAILY_ID).await?;
            }
        }
        Ok(())
    }

    fn check_wire(self, call: &RpcRequest) -> i64 {
        let (key, expected) = if matches!(self, Self::Poll) {
            assert_eq!(call.method, rpc::SEND_MEDIA);
            let key = p::SendMediaRequest::decode(&*call.payload)
                .unwrap()
                .idempotency_key;
            let poll = p::PollSource {
                question: TEXT.into(),
                answers: [(" z ", 0), ("二\n", 1), (" a", 2)]
                    .into_iter()
                    .map(|(text, option)| p::PollAnswer {
                        text: text.into(),
                        option: vec![option].into(),
                    })
                    .collect(),
                ..Default::default()
            };
            (
                key,
                p::SendMediaRequest {
                    target: Some(TARGET),
                    idempotency_key: key,
                    media: Some(p::MediaSource {
                        media: Some(p::media_source::Media::Poll(poll)),
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        } else {
            assert_eq!(call.method, rpc::SEND_MESSAGE);
            let key = p::SendMessageRequest::decode(&*call.payload)
                .unwrap()
                .idempotency_key;
            let reply_to = match self {
                Self::Reply(thread_root_id) => Some(p::ReplyInput {
                    reply_to_message_id: MESSAGE,
                    thread_root_id,
                    ..Default::default()
                }),
                Self::Daily => Some(p::ReplyInput {
                    daily_id: Some(DAILY_ID),
                    ..Default::default()
                }),
                _ => None,
            };
            (
                key,
                p::SendMessageRequest {
                    target: Some(TARGET),
                    message: TEXT.into(),
                    idempotency_key: key,
                    reply_to,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        };
        assert_ne!(key, 0);
        assert!(call.payload == expected, "unexpected command bytes");
        key
    }
}

#[derive(Default)]
struct Ledger {
    calls: Vec<RpcRequest>,
    effects: HashSet<i64>,
}

#[derive(Clone, Copy, Debug)]
enum Response {
    Deny(syntra_core::ErrorCode),
    Lose,
    Unavailable,
    Withhold,
}

async fn connect(
    listener: &TcpListener,
    db: Arc<Storage>,
    writer: Writer,
    ledger: Arc<Mutex<Ledger>>,
    response: Response,
    committed: Arc<Notify>,
) -> (Client, syntra_net::tcp::HostHandle) {
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(1),
        db,
    );
    client.set_principal_user_id(42).await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let accept = async {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |call, _| {
                let outcome = if call.method == accountservice::GET_SESSIONS {
                    Some(Outcome::Payload(vec![]))
                } else {
                    let mut log = ledger.lock().unwrap();
                    log.calls.push(call);
                    let key = writer.check_wire(log.calls.last().unwrap());
                    match response {
                        Response::Deny(code) => Some(Outcome::Error(RpcError {
                            code: code as i32,
                            message: "denied".into(),
                        })),
                        Response::Unavailable => {
                            log.effects.insert(key);
                            Some(Outcome::Error(RpcError {
                                code: syntra_core::ErrorCode::Unavailable as i32,
                                message: "outcome unknown".into(),
                            }))
                        }
                        Response::Lose | Response::Withhold => {
                            log.effects.insert(key);
                            committed.notify_one();
                            matches!(response, Response::Withhold).then(|| Outcome::Payload(vec![]))
                        }
                    }
                };
                async move {
                    let Some(outcome) = outcome else {
                        return std::future::pending().await;
                    };
                    Frame {
                        body: Some(Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                        ..Default::default()
                    }
                }
            },
        )
        .await
        .unwrap()
    };
    let (host, ready) = tokio::join!(accept, client.connect());
    ready.unwrap();
    (client, host)
}

async fn exercise(writer: Writer, response: Response) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chat.sqlite");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let committed = Arc::new(Notify::new());
    let origin = open().authored_cache_identity().unwrap();
    let (client, host) = connect(
        &listener,
        open(),
        writer,
        ledger.clone(),
        response,
        committed.clone(),
    )
    .await;
    let chat = client.chat(ChatId::User(AUTHOR)).unwrap();
    if let Some(lane) = writer.lane() {
        let account = match lane {
            Lane::Reply => format!("reply.user:{AUTHOR}"),
            Lane::Poll => format!("poll.user:{AUTHOR}"),
            Lane::Daily(id) => format!("reply.{AUTHOR}.{id}"),
            Lane::Schedule => unreachable!(),
        };
        client
            .sending()
            .legacy_authored_slot(42, TARGET, &account)
            .await
            .unwrap()
            .bind_origin(
                42,
                &support::trust(),
                ("127.0.0.1", client.config().primary_port),
                Some(WIRE),
                (&origin, 0),
            )
            .await
            .unwrap()
            .verify_fresh()
            .await
            .unwrap();
    }
    if let Response::Deny(code) = response {
        let denied = writer.submit(&chat, false).await;
        if code == syntra_core::ErrorCode::PermissionDenied {
            // This denial also withdraws read admission. Inspect the durable result
            // only after another authenticated Returning connection.
            assert!(
                matches!(
                    denied,
                    Err(SendError::Rpc(tinkle_sdk::TinkleError::Sync(_)))
                ),
                "{writer:?}: {denied:?}"
            );
            assert!(chat.pending_text().await.is_err());
        } else {
            denied.unwrap();
        }
        client.close().await;
        host.close().await;
        drop((chat, client));
        let (client, host) = connect(
            &listener,
            open(),
            writer,
            ledger.clone(),
            response,
            committed,
        )
        .await;
        let chat = client.chat(ChatId::User(AUTHOR)).unwrap();
        if let Some(lane) = writer.lane() {
            let rejected = chat.local_authored_send(lane).await.unwrap().unwrap();
            assert_eq!(rejected.state, State::Rejected);
            assert!(!rejected.can_retry);
        } else {
            assert!(chat.pending_text().await.unwrap().is_empty());
            let jobs = client.sending().jobs().await.unwrap();
            assert_eq!(jobs.len(), 1);
            assert_eq!(jobs[0].state, super::OutgoingState::Rejected);
        }
        client.close().await;
        host.close().await;
        let log = ledger.lock().unwrap();
        assert_eq!(log.calls.len(), 1);
        assert!(log.effects.is_empty());
        return;
    }
    if matches!(response, Response::Lose) {
        // Lose both the RPC reply and the caller's waiter after the remote commit.
        tokio::select! {
            result = writer.submit(&chat, false) => panic!("unexpected completion: {result:?}"),
            () = committed.notified() => {}
        }
    } else {
        // An uncertain result with the caller still waiting must not trigger a retry either.
        writer.submit(&chat, false).await.unwrap();
    }
    assert_eq!(ledger.lock().unwrap().calls.len(), 1);
    host.close().await;
    client.close().await;
    drop((chat, client));
    let (client, host) = connect(
        &listener,
        open(),
        writer,
        ledger.clone(),
        Response::Withhold,
        committed,
    )
    .await;
    let chat = client.chat(ChatId::User(AUTHOR)).unwrap();
    assert!(matches!(
        writer.submit(&chat, true).await,
        Err(SendError::Conflict)
    ));
    assert_eq!(ledger.lock().unwrap().calls.len(), 1);
    if let Some(lane) = writer.lane() {
        let old = chat.local_authored_send(lane).await.unwrap().unwrap();
        assert_eq!(old.state, State::Unconfirmed);
        assert!(old.can_retry && !old.can_dismiss);
        let send = client.sending();
        let done = send
            .retry_authored_send(42, TARGET, old.operation_id.clone(), old.revision, None)
            .await
            .unwrap();
        assert_eq!(done.operation_id, old.operation_id);
        assert_eq!(done.state, State::AcceptedWithheld);
        assert!(!done.can_retry);
        assert!(matches!(
            send.retry_authored_send(42, TARGET, done.operation_id.clone(), done.revision, None)
                .await,
            Err(SendError::Conflict)
        ));
        assert!(matches!(
            writer.submit(&chat, false).await,
            Err(SendError::Conflict)
        ));
        assert_eq!(chat.local_authored_send(lane).await.unwrap(), Some(done));
    } else {
        let ids = chat.pending_text().await.unwrap();
        assert_eq!(ids.len(), 1);
        let key = writer.check_wire(&ledger.lock().unwrap().calls[0]);
        assert_eq!(ids[0], format!("text:{}", key as u64));
        let done = chat.resume_text(ids[0].clone()).await.unwrap();
        assert_eq!(done.operation_id, ids[0]);
        assert!(matches!(done.outcome, TextOutcome::AcceptedWithheld(None)));
        assert!(matches!(
            chat.resume_text(done.operation_id).await,
            Err(SendError::Conflict)
        ));
        assert!(chat.pending_text().await.unwrap().is_empty());
    }
    client.close().await;
    host.close().await;
    let log = ledger.lock().unwrap();
    assert_eq!(log.calls.len(), 2);
    assert!(log.calls[0].payload == log.calls[1].payload);
    assert_eq!(log.effects.len(), 1);
}

#[tokio::test]
async fn chat_commands_count_denials_and_retry_only_the_original_after_loss() {
    for writer in [
        Writer::Text,
        Writer::Reply(None),
        Writer::Reply(Some(ROOT)),
        Writer::Poll,
        Writer::Daily,
    ] {
        let mut responses = vec![
            Response::Deny(syntra_core::ErrorCode::PermissionDenied),
            Response::Lose,
            Response::Unavailable,
        ];
        if matches!(writer, Writer::Daily) {
            // A hidden publication and a refused DM both leave zero remote effects.
            responses.push(Response::Deny(syntra_core::ErrorCode::NotFound));
        }
        for response in responses {
            tokio::time::timeout(
                Duration::from_secs(15),
                Box::pin(exercise(writer, response)),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out: {writer:?} {response:?}"));
        }
    }
}

#[tokio::test]
async fn invalid_daily_destinations_never_dispatch_and_signed_text_resumes_exactly() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (_dir, db) = super::disk();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ledger = Arc::new(Mutex::new(Ledger::default()));
        let (client, host) = connect(
            &listener,
            db,
            Writer::Text,
            ledger.clone(),
            Response::Withhold,
            Arc::new(Notify::new()),
        )
        .await;
        for id in [ChatId::Room(AUTHOR), ChatId::User(42)] {
            let chat = client.chat(id).unwrap();
            assert!(matches!(
                chat.send_daily_reply(TEXT.into(), DAILY_ID).await,
                Err(SendError::InvalidRequest)
            ));
        }
        let chat = client.chat(ChatId::User(AUTHOR)).unwrap();
        assert!(matches!(
            chat.send_authored(Input::DailyReply {
                text: TEXT.into(),
                author_id: AUTHOR + 1,
                daily_id: DAILY_ID,
            })
            .await,
            Err(SendError::InvalidRequest)
        ));
        for id in [0, -1] {
            assert!(matches!(
                chat.send_daily_reply(TEXT.into(), id).await,
                Err(SendError::Rpc(tinkle_sdk::TinkleError::Codec(_)))
            ));
        }
        assert!(client.sending().jobs().await.unwrap().is_empty());
        assert!(ledger.lock().unwrap().calls.is_empty());
        let id = format!("text:{}", i64::MIN as u64);
        client
            .sending()
            .enqueue(
                id.clone(),
                OutgoingRequest::Text(p::SendMessageRequest {
                    target: Some(TARGET),
                    message: TEXT.into(),
                    idempotency_key: i64::MIN,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let result = chat.resume_text(id).await.unwrap();
        assert!(matches!(
            result.outcome,
            TextOutcome::AcceptedWithheld(None)
        ));
        client.close().await;
        host.close().await;
        let log = ledger.lock().unwrap();
        assert_eq!(log.calls.len(), 1);
        assert_eq!(Writer::Text.check_wire(&log.calls[0]), i64::MIN);
    })
    .await
    .unwrap();
}
