use super::*;
use methods::messagesservice as m;
use tinkle_sdk::own_dialog::{Command, Outcome};

#[tokio::test]
async fn owner_acknowledgments_keep_thread_mentions_and_reactions_separate() {
    use tokio::sync::{mpsc, oneshot};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap()),
    );
    client.set_principal_user_id(42).await;
    let (tx, mut calls) = mpsc::channel(2);
    let server = async {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let stream = listener.accept().await.unwrap().0;
        support::accept_with_security(stream, security, move |req, _| {
            let tx = tx.clone();
            async move {
                let bytes = if req.method == methods::accountservice::GET_SESSIONS {
                    vec![]
                } else {
                    let (reply, rx) = oneshot::channel();
                    tx.send((req, reply)).await.unwrap();
                    rx.await.unwrap()
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (connected, host) = tokio::join!(client.connect(), server);
    connected.unwrap();
    let peer = target().unwrap();
    let thread = || Command::Thread {
        root: 17,
        message_id: i64::MAX,
    };
    for command in [thread(), Command::Mentions, Command::Reactions] {
        assert!(client.own_dialog_command(71, peer, command).await.is_err());
    }
    for (root, message_id) in [(0, 9), (1, 0)] {
        assert!(client
            .own_dialog_command(42, peer, Command::Thread { root, message_id })
            .await
            .is_err());
    }
    assert!(calls.is_empty());
    let target = Some(peer);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for method in [m::READ_THREAD, m::READ_MENTIONS, m::READ_REACTIONS] {
            for case in ["confirmed", "rejected", "lost", "readback"] {
                let success = case != "rejected";
                let (command, expected, response) = match method {
                    m::READ_THREAD => (
                        thread(),
                        p::ReadThreadRequest {
                            target,
                            thread_root_id: 17,
                            read_max_id: i64::MAX,
                        }
                        .encode_to_vec(),
                        p::ReadThreadResponse {
                            success,
                            updates: vec![],
                        }
                        .encode_to_vec(),
                    ),
                    m::READ_MENTIONS => (
                        Command::Mentions,
                        p::ReadMentionsRequest {
                            target,
                            thread_root_id: None,
                        }
                        .encode_to_vec(),
                        p::ReadMentionsResponse {
                            success,
                            updates: vec![],
                        }
                        .encode_to_vec(),
                    ),
                    _ => (
                        Command::Reactions,
                        p::ReadReactionsRequest {
                            target,
                            thread_root_id: None,
                        }
                        .encode_to_vec(),
                        p::ReadReactionsResponse {
                            success,
                            updates: vec![],
                        }
                        .encode_to_vec(),
                    ),
                };
                let run = client.own_dialog_command(42, peer, command);
                let (result, ()) = tokio::join!(run, async {
                    let (req, reply) = calls.recv().await.unwrap();
                    assert_eq!(req.method, method);
                    assert_eq!(req.payload, expected);
                    reply
                        .send(if case == "lost" { vec![255] } else { response })
                        .unwrap();
                    let (req, reply) = calls.recv().await.unwrap();
                    assert_eq!(req.method, m::GET_DIALOGS);
                    let page = p::GetDialogsResponse {
                        dialogs: vec![p::Dialog {
                            target,
                            read_inbox_max_id: 8,
                            unread_mention_count: Some(0),
                            unread_reaction_count: None,
                            ..Default::default()
                        }],
                        ..Default::default()
                    };
                    reply
                        .send(if case == "readback" {
                            vec![255]
                        } else {
                            page.encode_to_vec()
                        })
                        .unwrap();
                });
                let receipt = result.unwrap();
                match case {
                    "lost" => assert!(matches!(receipt.outcome, Outcome::Unconfirmed)),
                    "rejected" => assert!(matches!(receipt.outcome, Outcome::Rejected)),
                    _ => assert!(matches!(receipt.outcome, Outcome::Confirmed)),
                }
                if case == "readback" {
                    assert!(receipt.snapshot.is_none());
                } else {
                    let row = receipt.snapshot.unwrap().dialog;
                    assert_eq!(row.read_inbox_max_id, 8);
                    assert_eq!(row.unread_mention_count, Some(0));
                    assert_eq!(row.unread_reaction_count, None);
                }
                assert!(calls.is_empty());
            }
        }
    })
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

/// Two fresh SQLite clients, one source. Empty pages and empty mutation replies are intentional.
#[tokio::test]
async fn own_dialog_uses_original_revision_and_never_replays_an_orphan() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let peer = target().unwrap();
    let source = Arc::new(Mutex::new((
        p::Dialog {
            target: Some(peer),
            draft_dialog_id: Some(730),
            draft_revision: Some(0),
            unread_count: 1,
            ..Default::default()
        },
        0,
        Vec::new(),
    )));
    let remote = source.clone();
    let server = tokio::spawn(async move {
        let mut hosts = Vec::new();
        for _ in 0..2 {
            let remote = remote.clone();
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let remote = remote.clone();
                        async move {
                            let mut s = remote.lock().unwrap();
                            let bytes = match req.method.as_str() {
                                m::GET_DIALOGS => {
                                    let r = p::GetDialogsRequest::decode(req.payload.as_slice())
                                        .unwrap();
                                    assert_eq!(r.hash, 0);
                                    assert_eq!(r.space_id, None);
                                    if let Some(cursor) = r.cursor {
                                        assert_eq!(cursor, " next /+ ");
                                        p::GetDialogsResponse {
                                            dialogs: vec![s.0.clone()],
                                            ..Default::default()
                                        }
                                    } else {
                                        p::GetDialogsResponse {
                                            next_cursor: Some(" next /+ ".into()),
                                            ..Default::default()
                                        }
                                    }
                                    .encode_to_vec()
                                }
                                m::SET_DRAFT => {
                                    let r =
                                        p::SetDraftRequest::decode(req.payload.as_slice()).unwrap();
                                    assert_eq!(
                                        (r.target, r.expected_dialog_id, r.expected_draft_revision),
                                        (Some(peer), Some(730), s.0.draft_revision)
                                    );
                                    s.1 += 1;
                                    s.0.draft_revision = Some(s.1);
                                    s.0.draft = r.draft;
                                    if s.1 == 2 {
                                        vec![255]
                                    } else {
                                        vec![]
                                    } // Commit, lose the decodable reply.
                                }
                                m::MARK_HISTORY_READ => {
                                    let r =
                                        p::MarkHistoryReadRequest::decode(req.payload.as_slice())
                                            .unwrap();
                                    assert_eq!((r.target, r.max_id), (Some(peer), 17));
                                    s.0.read_inbox_max_id = 17;
                                    s.0.unread_count = 0;
                                    p::MarkHistoryReadResponse {
                                        success: true,
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                m::SEND_MESSAGE => {
                                    let r = p::SendMessageRequest::decode(req.payload.as_slice())
                                        .unwrap();
                                    s.2.push((
                                        r.clear_draft,
                                        r.clear_draft_dialog_id,
                                        r.clear_draft_revision,
                                    ));
                                    vec![]
                                }
                                methods::accountservice::GET_SESSIONS => vec![],
                                _ => panic!("unexpected RPC"),
                            };
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(bytes)),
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
    let open = || {
        Client::new_sqlite(
            config.clone(),
            returning(),
            Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap()),
        )
    };
    let a = open();
    a.set_principal_user_id(42).await;
    a.connect().await.unwrap();
    let empty = a.load_own_dialog(42, peer).await.unwrap().basis.unwrap();
    let saved = a
        .own_dialog_command(
            42,
            peer,
            Command::Save {
                basis: empty.clone(),
                text: "first".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(saved.outcome, Outcome::Confirmed));
    let read = a
        .own_dialog_command(42, peer, Command::History { message_id: 17 })
        .await
        .unwrap()
        .snapshot
        .unwrap();
    assert_eq!(
        (
            read.dialog.read_inbox_max_id,
            read.dialog.unread_count,
            read.dialog.read_outbox_max_id
        ),
        (17, 0, None)
    );
    let b = open();
    b.set_principal_user_id(42).await;
    b.connect().await.unwrap();
    let hosts = server.await.unwrap();
    let observed = b.load_own_dialog(42, peer).await.unwrap();
    assert_eq!(observed.dialog.draft.unwrap().message, "first");
    assert_eq!(observed.dialog.read_inbox_max_id, 17);
    let lost = b
        .own_dialog_command(
            42,
            peer,
            Command::Save {
                basis: observed.basis.unwrap(),
                text: "second".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(lost.outcome, Outcome::Unconfirmed));
    assert_eq!(
        lost.snapshot.unwrap().dialog.draft.unwrap().message,
        "second"
    );
    let stale = a
        .own_dialog_command(
            42,
            peer,
            Command::Clear {
                basis: read.basis.unwrap(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(stale.outcome, Outcome::Stale));
    assert!(a.load_own_dialog(43, peer).await.is_err());
    let cached = a.cached_own_dialog(42, peer).await.unwrap().unwrap();
    assert_eq!(cached.dialog.draft.unwrap().message, "second");
    assert!(cached.basis.is_none());
    assert!(a.cached_own_dialog(43, peer).await.is_err());
    a.sending().send_text(peer, "second".into()).await.unwrap();
    a.send_restored_draft(
        42,
        peer,
        "second".into(),
        stale.snapshot.unwrap().basis.unwrap(),
    )
    .await
    .unwrap();
    {
        let s = source.lock().unwrap();
        assert_eq!(s.1, 2);
        assert_eq!(s.2, [(None, None, None), (Some(true), Some(730), Some(2))]);
    }
    a.close().await;
    b.close().await;
    for host in hosts {
        host.close().await;
    }
}
