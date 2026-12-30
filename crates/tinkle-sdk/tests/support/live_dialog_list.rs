use super::*;
use tinkle_sdk::{chats::ChatRevisionSubscription, ChatId, TinkleError};
use tokio::{
    sync::{mpsc, oneshot},
    time::{timeout, Duration},
};

fn room(id: i64) -> Option<p::Target> {
    Some(p::Target {
        kind: Some(p::target::Kind::ChatId(id)),
    })
}
fn page(ids: &[i64], head: i64) -> p::GetDialogsResponse {
    p::GetDialogsResponse {
        dialogs: ids
            .iter()
            .map(|&id| p::Dialog {
                target: room(id),
                top_message: head,
                unread_count: head as i32,
                unread_mention_count: Some(head - 1),
                unread_reaction_count: Some(0),
                read_inbox_max_id: head - 1,
                pinned: id == 2,
                space_id: head,
                draft_dialog_id: Some(head),
                draft_revision: Some(1),
                ..Default::default()
            })
            .collect(),
        messages: ids
            .iter()
            .map(|&id| p::Message {
                target: room(id),
                message_id: head,
                from_id: 42,
                accept_seq: Some(head),
                message: format!("preview {head}"),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
async fn push<M: Message>(host: &syntra_runtime::Host, url: &str, m: M) {
    host.notify(
        prost_types::Any {
            type_url: url.into(),
            value: m.encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
}
type Request = (p::GetDialogsRequest, oneshot::Sender<p::GetDialogsResponse>);
async fn answer(
    rx: &mut mpsc::Receiver<Request>,
    page: p::GetDialogsResponse,
    cursor: Option<&str>,
) {
    let (req, tx) = rx.recv().await.unwrap();
    assert_eq!(req.cursor.as_deref(), cursor);
    assert_eq!(
        (req.hash, req.space_id, req.offset_date, req.offset_peer_id),
        (0, None, None, None)
    );
    tx.send(page).unwrap();
}

fn continued(ids: &[i64], next: &str) -> p::GetDialogsResponse {
    p::GetDialogsResponse {
        next_cursor: Some(next.into()),
        ..page(ids, 10)
    }
}

async fn paging() -> (Client, syntra_net::tcp::HostHandle, mpsc::Receiver<Request>) {
    paging_server(None).await
}

async fn paging_server(
    targets: Option<mpsc::UnboundedSender<&'static str>>,
) -> (Client, syntra_net::tcp::HostHandle, mpsc::Receiver<Request>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        support::source(),
        Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap()),
    );
    let (ask, reads) = mpsc::channel::<Request>(1);
    let server = tokio::spawn(async move {
        let mut sec = support::server_security();
        sec.mode = Mode::Returning;
        sec.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, sec, move |req, _| {
            let ask = ask.clone();
            let targets = targets.clone();
            async move {
                let bytes = match req.method.as_str() {
                    methods::messagesservice::GET_DIALOGS => {
                        let (tx, rx) = oneshot::channel();
                        ask.send((p::GetDialogsRequest::decode(&*req.payload).unwrap(), tx))
                            .await
                            .unwrap();
                        rx.await.unwrap().encode_to_vec()
                    }
                    methods::messagesservice::LIST_MESSAGE_CHANGES => {
                        targets.unwrap().send("journal").unwrap();
                        p::ListMessageChangesResponse {
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    methods::messagesservice::GET_HISTORY => {
                        targets.unwrap().send("history").unwrap();
                        p::GetHistoryResponse {
                            more_available: Some(false),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    methods::accountservice::GET_SESSIONS
                    | methods::paymentsservice::GET_MY_ENTITLEMENTS
                    | methods::helpservice::GET_CONFIG
                    | methods::helpservice::GET_APP_CONFIG
                    | methods::messagesservice::SET_DIALOG_PIN => vec![],
                    methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                        sequence: p::KeepAliveRequest::decode(&*req.payload).unwrap().sequence,
                    }
                    .encode_to_vec(),
                    _ => panic!("unexpected RPC: {}", req.method),
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(rpc_result::Outcome::Payload(bytes)),
                    })),
                }
            }
        })
        .await
        .unwrap()
    });
    push_enrollment::restore(&c, &support::trust(), 42).await;
    (c, server.await.unwrap(), reads)
}

#[tokio::test]
async fn supervised_scan_crosses_empty_and_moved_rows_without_losing_target_kind() {
    timeout(Duration::from_secs(5), async {
        let (c, h, mut reads) = paging().await;
        let revisions = c.subscribe_chat_revisions(42).await.unwrap();
        let initial = revisions.next().await.unwrap().unwrap();
        c.start(vec![]).await.unwrap();
        c.messages()
            .set_dialog_pin(p::SetDialogPinRequest {
                target: room(7),
                pinned: true,
            })
            .await
            .unwrap();
        answer(&mut reads, continued(&[], " /+ "), None).await;
        answer(&mut reads, continued(&[7], "B"), Some(" /+ ")).await;
        assert!(revisions.next().await.unwrap().unwrap().revision > initial.revision);
        let head = c.local_chat_page(None, None, 1).await.unwrap();
        assert_eq!(head.chats[0].target_key, "target:room:7");
        assert!(head.next.is_none());
        answer(&mut reads, continued(&[], "C"), Some("B")).await;
        answer(&mut reads, continued(&[7], "D"), Some("C")).await;
        let mut user = continued(&[7], "");
        user.dialogs[0].target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        });
        user.messages.clear();
        user.dialogs[0].space_id = (1 << 53) + 1;
        answer(&mut reads, user, Some("D")).await;
        let first = loop {
            revisions.next().await.unwrap().unwrap();
            let page = c.local_chat_page(None, None, 1).await.unwrap();
            if page.next.is_some() {
                break page;
            }
        };
        let tail = c.local_chat_page(None, first.next, 1).await.unwrap();
        assert!(tail.next.is_none());
        assert_eq!(tail.revision, first.revision);
        let mut chats = first.chats;
        chats.extend(tail.chats);
        chats.sort_by(|a, b| a.target_key.cmp(&b.target_key));
        assert_eq!(chats.len(), 2);
        assert_eq!(chats[0].target_key, "target:room:7");
        assert_eq!(chats[1].target_key, "target:user:7");
        assert_eq!(chats[1].space_id, (1 << 53) + 1);
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn connected_observers_never_retrieve_even_with_pending_demand() {
    timeout(Duration::from_secs(5), async {
        let (tx, mut targets) = mpsc::unbounded_channel();
        let (c, h, mut reads) = paging_server(Some(tx)).await;
        let a = c.subscribe_chat_revisions(42).await.unwrap();
        let before = a.next().await.unwrap().unwrap();
        assert!(c.local_chats(1).await.unwrap().chats.is_empty());
        c.messages()
            .set_dialog_pin(p::SetDialogPinRequest {
                target: room(1),
                pinned: true,
            })
            .await
            .unwrap();
        let b = c.subscribe_chat_revisions(42).await.unwrap();
        let initial = b.next().await.unwrap().unwrap();
        assert_eq!(before, initial);
        let chat = c.chat(ChatId::Room(1)).unwrap();
        assert!(c.local_dialogs(42, 8).await.unwrap().is_empty());
        assert!(c
            .local_history(42, "target:room:1".into(), 8)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(c.local_chats(8).await.unwrap().revision, initial.revision);
        let history = chat.local_message_page(None, 8).await.unwrap();
        assert_eq!(history.revision, initial.revision);
        assert!(history.messages.is_empty());
        assert!(chat.local_message(10).await.unwrap().messages[0].is_none());
        let thread = chat.thread(10).unwrap();
        assert!(thread.local_messages(None, 8).await.unwrap().root.is_none());
        tokio::select! {
            _ = reads.recv() => panic!("reader attempted retrieval"),
            _ = targets.recv() => panic!("reader attempted target retrieval"),
            _ = a.next() => panic!("hint published without a commit"),
            _ = b.next() => panic!("hint published without a commit"),
            _ = tokio::time::sleep(Duration::from_millis(350)) => {},
        }
        c.start(vec![]).await.unwrap();
        let (left, right, ()) = tokio::join!(a.next(), b.next(), async {
            answer(&mut reads, continued(&[], "hidden"), None).await;
            answer(&mut reads, page(&[1], 10), Some("hidden")).await;
        });
        let late = c.subscribe_chat_revisions(42).await.unwrap();
        let committed = late.next().await.unwrap().unwrap();
        assert!(committed.revision > initial.revision);
        for revision in [left, right] {
            assert_eq!(revision.unwrap().unwrap(), committed);
        }
        for limit in [1, 8] {
            let snapshot = c.local_chats(limit).await.unwrap();
            assert_eq!(snapshot.revision, committed.revision);
            assert_eq!(snapshot.chats[0].top_message, 10);
        }
        let snapshot = chat.local_messages(8).await.unwrap();
        assert_eq!(snapshot.messages[0].message_id, 10);
        assert!(timeout(Duration::from_millis(150), reads.recv())
            .await
            .is_err());
        assert!(targets.try_recv().is_err());
        c.close().await;
        h.close().await;

        // Replay the same hint and pages without creating any reader until after commit.
        let (c, h, mut reads) = paging().await;
        c.start(vec![]).await.unwrap();
        c.messages()
            .set_dialog_pin(p::SetDialogPinRequest {
                target: room(1),
                pinned: true,
            })
            .await
            .unwrap();
        answer(&mut reads, continued(&[], "hidden"), None).await;
        answer(&mut reads, page(&[1], 10), Some("hidden")).await;
        let db = c.sqlite_storage().unwrap();
        while db.own_dialog_proto("user:42", "room", 1).unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let late = c.subscribe_chat_revisions(42).await.unwrap();
        assert_eq!(late.next().await.unwrap().unwrap(), committed);
        let snapshot = c.local_chats(8).await.unwrap();
        assert_eq!(snapshot.revision, committed.revision);
        assert_eq!(snapshot.chats[0].top_message, 10);
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn supervised_scan_rejects_cyclic_page_before_publication_and_restarts_at_head() {
    timeout(Duration::from_secs(5), async {
        let (c, h, mut reads) = paging().await;
        let b = c.subscribe_chat_revisions(42).await.unwrap();
        b.next().await.unwrap().unwrap();
        c.start(vec![]).await.unwrap();
        let hint = || {
            push(
                &h.host,
                "type.googleapis.com/tinkle.v1.DialogChanged",
                p::DialogChanged { target: room(1) },
            )
        };
        hint().await;
        answer(&mut reads, continued(&[], "hidden"), None).await;
        answer(&mut reads, continued(&[1], "B"), Some("hidden")).await;
        b.next().await.unwrap().unwrap();
        assert_eq!(c.local_chats(1).await.unwrap().chats[0].peer_id, 1);
        answer(&mut reads, continued(&[2], "hidden"), Some("B")).await;
        assert!(timeout(Duration::from_millis(150), b.next()).await.is_err());
        assert!(!c
            .sqlite_storage()
            .unwrap()
            .list_dialogs("user:42", 10)
            .unwrap()
            .iter()
            .any(|d| d.peer_id == 2));
        hint().await;
        answer(&mut reads, continued(&[], "hidden"), None).await;
        answer(&mut reads, page(&[3], 11), Some("hidden")).await;
        b.next().await.unwrap().unwrap();
        let first = c.local_chat_page(None, None, 1).await.unwrap();
        let snapshot = c.local_chats(2).await.unwrap();
        assert!(snapshot.chats.iter().any(|d| d.peer_id == 3));
        assert!(first.next.is_some());
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.DialogRemoved",
            p::DialogRemoved { target: room(3) },
        )
        .await;
        notification_barrier(&c, &h.host).await;
        assert!(timeout(Duration::from_millis(150), b.next()).await.is_err());
        answer(&mut reads, page(&[], 12), None).await;
        b.next().await.unwrap().unwrap();
        assert!(c.local_chat_page(None, first.next, 1).await.is_err());
        answer(&mut reads, page(&[1], 12), None).await;
        b.next().await.unwrap().unwrap();
        assert_eq!(c.local_dialogs(42, 8).await.unwrap().len(), 1);
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

// The ordered pump has processed earlier hints when this marker arrives.
async fn notification_barrier(c: &Client, host: &syntra_runtime::Host) {
    push(
        host,
        tinkle_sdk_schema::sync::CALL_UPDATE_URL,
        p::Update {
            change: Some(p::update::Change::CallHistoryChanged(Default::default())),
        },
    )
    .await;
    while !matches!(
        c.next_event().await,
        Some(tinkle_sdk::SyncEvent::CallsChanged)
    ) {}
}

async fn cycle(reads: &mut mpsc::Receiver<Request>, ids: &[i64]) {
    answer(reads, continued(&[], "A"), None).await;
    answer(reads, continued(&[], "B"), Some("A")).await;
    answer(reads, continued(ids, "A"), Some("B")).await;
}

#[tokio::test]
async fn cyclic_removal_recheck_retains_membership_and_restarts_at_head() {
    timeout(Duration::from_secs(5), async {
        let (c, h, mut reads) = paging().await;
        let revisions = c.subscribe_chat_revisions(42).await.unwrap();
        revisions.next().await.unwrap().unwrap();
        let (result, ()) = tokio::join!(
            c.load_dialogs(Default::default()),
            answer(&mut reads, continued(&[7], "old"), None)
        );
        assert_eq!(result.unwrap().next_cursor.as_deref(), Some("old"));
        revisions.next().await.unwrap().unwrap();
        c.start(vec![]).await.unwrap();
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.DialogRemoved",
            p::DialogRemoved { target: room(7) },
        )
        .await;
        cycle(&mut reads, &[]).await;
        assert!(timeout(Duration::from_millis(150), revisions.next())
            .await
            .is_err());
        assert_eq!(c.local_dialogs(42, 1).await.unwrap().len(), 1);
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.DialogChanged",
            p::DialogChanged { target: room(7) },
        )
        .await;
        answer(&mut reads, page(&[7], 11), None).await;
        answer(&mut reads, page(&[7], 11), None).await;
        revisions.next().await.unwrap().unwrap();
        assert_eq!(c.local_chats(1).await.unwrap().chats[0].top_message, 11);
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cyclic_page_cannot_supply_push_route_or_draft_basis() {
    use tinkle_sdk::mobile_push::{Hint, PushPlatform};
    struct Consent;
    #[async_trait::async_trait]
    impl PushPlatform for Consent {
        async fn consent(&self, _: i64) -> Result<Option<f64>, TinkleError> {
            Ok(Some(1.))
        }
        fn token(&self, _: i64) -> Result<Option<Vec<u8>>, TinkleError> {
            unreachable!()
        }
        fn store_token(&self, _: i64, _: Option<Vec<u8>>) -> Result<(), TinkleError> {
            unreachable!()
        }
    }
    timeout(Duration::from_secs(5), async {
        let (c, h, mut reads) = paging().await;
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs_f64();
        let payload = br#"{"v":1,"account_id":"42","target_id":"7","target_kind":"room"}"#;
        let hint = Hint::capture(&c, payload, now, Some(42), &Consent)
            .await
            .unwrap()
            .unwrap();
        let (route, ()) = tokio::join!(c.mobile_open(42, &hint, &Consent), cycle(&mut reads, &[7]));
        assert!(matches!(route, Err(TinkleError::Codec(_))));
        assert!(c.local_dialogs(42, 1).await.unwrap().is_empty());
        let (owner, ()) = tokio::join!(
            c.load_own_dialog(42, room(7).unwrap()),
            cycle(&mut reads, &[7])
        );
        assert!(matches!(owner, Err(TinkleError::Codec(_))));
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn foreground_repairs_placement_and_removal_without_observers() {
    timeout(Duration::from_secs(10), async {
        let (tx, mut targets) = mpsc::unbounded_channel();
        let (c, h, mut reads) = paging_server(Some(tx)).await;
        let db = c.sqlite_storage().unwrap();
        let row = |id| db.own_dialog_proto("user:42", "room", id).unwrap();
        async fn caught_up(c: &Client, reads: &mut mpsc::Receiver<Request>, stage: &str) {
            while c.cloud_sync_status().await != tinkle_sdk::CloudSyncStatus::CaughtUp {
                if let Ok((req, _)) = reads.try_recv() {
                    panic!("unexpected discovery at {stage}: {:?}", req.cursor);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        c.start_foreground_sync().await.unwrap();
        answer(&mut reads, continued(&[7], "more"), None).await;
        // Target work gets a turn before discovery can finish.
        assert_eq!(
            timeout(Duration::from_secs(2), targets.recv())
                .await
                .unwrap(),
            Some("journal")
        );
        answer(&mut reads, continued(&[], "last"), Some("more")).await;
        assert_eq!(targets.recv().await, Some("history"));
        answer(&mut reads, page(&[8], 10), Some("last")).await;
        caught_up(&c, &mut reads, "initial").await;
        assert!(row(7).is_some() && row(8).is_some());

        let remove = || {
            push(
                &h.host,
                "type.googleapis.com/tinkle.v1.DialogRemoved",
                p::DialogRemoved { target: room(7) },
            )
        };
        remove().await;
        answer(&mut reads, continued(&[], "pending"), None).await;
        let (req, stale) = reads.recv().await.unwrap();
        assert_eq!(req.cursor.as_deref(), Some("pending"));
        c.messages()
            .set_dialog_pin(p::SetDialogPinRequest {
                target: room(7),
                pinned: true,
            })
            .await
            .unwrap();
        stale.send(page(&[], 11)).unwrap();
        answer(&mut reads, continued(&[], "recheck"), None).await;
        assert!(row(7).is_some(), "stale absence was committed");
        answer(&mut reads, page(&[7], 11), Some("recheck")).await;
        let mut placed = page(&[7], 11);
        placed.dialogs[0].pinned = true;
        answer(&mut reads, placed, None).await;
        caught_up(&c, &mut reads, "placement").await;
        let d = p::Dialog::decode(row(7).unwrap().as_slice()).unwrap();
        assert!(d.pinned && d.space_id == 11);
        assert!(row(8).is_some(), "ordinary omission pruned a dialog");

        remove().await;
        answer(&mut reads, continued(&[], "end"), None).await;
        answer(&mut reads, page(&[], 12), Some("end")).await;
        answer(&mut reads, page(&[], 12), None).await;
        caught_up(&c, &mut reads, "removal").await;
        assert!(row(7).is_none() && row(8).is_some());
        assert!(db
            .cached_message_ids("user:42", "target:room:7")
            .unwrap()
            .contains(&11));

        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.DialogChanged",
            p::DialogChanged { target: room(7) },
        )
        .await;
        answer(&mut reads, continued(&[], "new"), None).await;
        answer(&mut reads, page(&[7], 13), Some("new")).await;
        caught_up(&c, &mut reads, "recreation").await;
        let snapshot = c.local_chats(8).await.unwrap();
        assert_eq!(snapshot.chats.len(), 2);
        assert_eq!(snapshot.chats[0].space_id, 13);
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cloud_empty_cycle_fails_instead_of_claiming_exhaustion() {
    use tinkle_sdk::CloudSyncStatus;
    timeout(Duration::from_secs(4), async {
        let (c, h, mut reads) = paging().await;
        c.start_foreground_sync().await.unwrap();
        cycle(&mut reads, &[]).await;
        while c.cloud_sync_status().await != CloudSyncStatus::Failed {
            assert!(reads.try_recv().is_err());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}

async fn next_list(
    c: &Client,
    revisions: &ChatRevisionSubscription,
) -> tinkle_sdk::chats::ChatListSnapshot {
    // A concurrent session review can briefly own the enrollment lock on this fixture.
    let changed = loop {
        match revisions.next().await {
            Err(TinkleError::SecureStore) => tokio::task::yield_now().await,
            result => break result.unwrap().unwrap(),
        }
    };
    loop {
        match c.local_chats(8).await {
            Err(TinkleError::SecureStore) => tokio::task::yield_now().await,
            Err(TinkleError::Sync(reason)) if reason == "read scope changed" => {
                tokio::task::yield_now().await
            }
            result => {
                let snapshot = result.unwrap();
                assert!(snapshot.revision >= changed.revision);
                return snapshot;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn reply_and_live_hint_replace_open_list_without_rescanning_histories() {
    timeout(Duration::from_secs(12), async {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let db = Arc::new(tinkle_sdk::Storage::open_in_memory().unwrap());
        let c = Client::new_sqlite(
            support::config(l.local_addr().unwrap()),
            returning(),
            db.clone(),
        );
        c.set_principal_user_id(42).await;
        let (ask, mut reads) = mpsc::channel::<Request>(10);
        let edits = Arc::new(Mutex::new(Vec::new()));
        let trace = edits.clone();
        let server = tokio::spawn(async move {
            let mut sec = support::server_security();
            sec.mode = Mode::Returning;
            sec.store = Some(Arc::new(Keys));
            support::accept_with_security(l.accept().await.unwrap().0, sec, move |req, _| {
                let ask = ask.clone();
                let trace = trace.clone();
                async move {
                    let bytes = match req.method.as_str() {
                        methods::messagesservice::GET_DIALOGS => {
                            let (tx, rx) = oneshot::channel();
                            ask.send((p::GetDialogsRequest::decode(&*req.payload).unwrap(), tx))
                                .await
                                .unwrap();
                            rx.await.unwrap().encode_to_vec()
                        }
                        methods::messagesservice::SET_DRAFT
                        | methods::messagesservice::SET_DIALOG_PIN
                        | methods::messagesservice::MOVE_DIALOG_TO_SPACE => {
                            trace.lock().unwrap().push(req.method);
                            vec![]
                        }
                        methods::messagesservice::MARK_HISTORY_READ => p::MarkHistoryReadResponse {
                            success: true,
                            updates: vec![p::Update {
                                change: Some(p::update::Change::DialogChanged(p::DialogChanged {
                                    target: room(1),
                                })),
                            }],
                        }
                        .encode_to_vec(),
                        methods::accountservice::GET_SESSIONS => vec![],
                        methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(&*req.payload).unwrap().sequence,
                        }
                        .encode_to_vec(),
                        _ => panic!("unexpected RPC: {}", req.method),
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(rpc_result::Outcome::Payload(bytes)),
                        })),
                    }
                }
            })
            .await
            .unwrap()
        });
        c.connect().await.unwrap();
        let h = server.await.unwrap();
        c.start(vec![]).await.unwrap();
        // A connected cache miss must not fetch the head or track the room.
        assert!(c.local_dialogs(42, 8).await.unwrap().is_empty());
        assert!(c
            .local_history(42, "target:room:1".into(), 1)
            .await
            .unwrap()
            .is_empty());
        let revisions = c.subscribe_chat_revisions(42).await.unwrap();
        assert!(next_list(&c, &revisions).await.chats.is_empty());
        let (r, ()) = tokio::join!(
            c.load_dialogs(Default::default()),
            answer(&mut reads, page(&[1], 10), None)
        );
        r.unwrap();
        assert_eq!(next_list(&c, &revisions).await.chats.len(), 1);
        c.messages()
            .mark_history_read(p::MarkHistoryReadRequest {
                target: room(1),
                max_id: 10,
            })
            .await
            .unwrap();
        // The supervisor starts the repair even with no pending pull.
        let (req, reply) = reads.recv().await.unwrap();
        assert_eq!((req.cursor, req.hash, req.space_id), (None, 0, None));
        let cached = c.local_dialogs(42, 8).await.unwrap();
        assert_eq!(cached.len(), 1);
        assert_eq!(
            (cached[0].target_key.as_str(), cached[0].top_message),
            ("target:room:1", 10)
        );
        assert!(reads.try_recv().is_err());
        reply.send(page(&[2, 1], 11)).unwrap();
        let snapshot = next_list(&c, &revisions).await;
        assert_eq!(
            snapshot.chats.iter().map(|r| r.peer_id).collect::<Vec<_>>(),
            [2, 1]
        );
        assert!(snapshot.chats[0].pinned);
        assert_eq!(snapshot.chats[1].unread_count, 11);
        assert_eq!(snapshot.chats[1].read_inbox_max_id, 10);
        assert_eq!(
            (
                snapshot.chats[1].space_id,
                snapshot.chats[1].unread_mention_count,
                snapshot.chats[1].unread_reaction_count
            ),
            (11, Some(10), Some(0))
        );
        assert!(snapshot
            .chats
            .iter()
            .all(|d| d.preview.as_ref().unwrap().text == "preview 11"));

        // A live leaf starts a read. An empty interactive reply arrives before that read returns.
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.DraftChanged",
            p::DraftChanged {
                target: room(2),
                draft_dialog_id: 11,
                draft_revision: 2,
                ..Default::default()
            },
        )
        .await;
        let (snapshot, ()) = tokio::join!(next_list(&c, &revisions), async {
            let (_, old) = reads.recv().await.unwrap();
            c.messages()
                .set_draft(p::SetDraftRequest {
                    target: room(1),
                    ..Default::default()
                })
                .await
                .unwrap();
            old.send(page(&[9], 12)).unwrap();
            answer(&mut reads, page(&[1, 3], 13), None).await;
        });
        assert_eq!(
            snapshot.chats.iter().map(|r| r.peer_id).collect::<Vec<_>>(),
            [2, 1, 3]
        );
        assert!(
            db.own_dialog_proto("user:42", "room", 9).unwrap().is_none(),
            "late page committed"
        );
        assert!(
            db.own_dialog_proto("user:42", "room", 2).unwrap().is_some(),
            "ordinary omission deleted row"
        );
        c.messages()
            .set_dialog_pin(p::SetDialogPinRequest {
                target: room(2),
                pinned: true,
            })
            .await
            .unwrap();
        c.messages()
            .move_dialog_to_space(p::MoveDialogToSpaceRequest {
                target: room(2),
                space_id: 4,
            })
            .await
            .unwrap();
        let (next, ()) = tokio::join!(next_list(&c, &revisions), async {
            let (_, stale) = reads.recv().await.unwrap();
            push(
                &h.host,
                "type.googleapis.com/tinkle.v1.MessageAdded",
                p::MessageAdded {
                    message: Some(page(&[1], 14).messages.remove(0)),
                },
            )
            .await;
            notification_barrier(&c, &h.host).await;
            stale.send(page(&[19], 1)).unwrap();
            answer(&mut reads, page(&[2, 3, 1], 14), None).await;
        });
        assert!(db
            .own_dialog_proto("user:42", "room", 19)
            .unwrap()
            .is_none());
        assert_eq!(next.chats[0].top_message, 14);
        assert_eq!(edits.lock().unwrap().len(), 3, "mutation replay");
        // First recheck finds a recreated target beyond an empty filtered page. Second confirms removal.
        for recreated in [true, false] {
            let removed = p::DialogRemoved { target: room(2) };
            if recreated {
                push(
                    &h.host,
                    tinkle_sdk_schema::sync::DIALOG_UPDATE_URL,
                    p::Update {
                        change: Some(p::update::Change::DialogRemoved(removed)),
                    },
                )
                .await;
            } else {
                push(
                    &h.host,
                    "type.googleapis.com/tinkle.v1.DialogRemoved",
                    removed,
                )
                .await;
            }
            let ids = if recreated { vec![2, 1] } else { vec![1] };
            let (next, ()) = tokio::join!(next_list(&c, &revisions), async {
                answer(
                    &mut reads,
                    p::GetDialogsResponse {
                        next_cursor: Some("recheck".into()),
                        ..Default::default()
                    },
                    None,
                )
                .await;
                answer(&mut reads, page(&ids, 15), Some("recheck")).await;
                answer(&mut reads, page(&ids, 15), None).await;
            });
            // Omitted room 3 remains, and a confirmed removal may publish before hydration.
            assert_eq!(next.chats.len(), ids.len() + 1);
            assert_eq!(
                db.own_dialog_proto("user:42", "room", 2).unwrap().is_some(),
                recreated
            );
        }
        assert!(db
            .cached_message_ids("user:42", "target:room:2")
            .unwrap()
            .contains(&15));
        let placeholder = tinkle_sdk_storage::DialogRow {
            peer_kind: "room".into(),
            peer_id: 2,
            top_message: 15,
            unread_count: 0,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            pinned: false,
            proto: p::Dialog::default().encode_to_vec(),
            origin_stream: "target:room:2".into(),
            read_state_pending: false,
        };
        let proof = db
            .capture_message_scope("user:42", "target:room:2")
            .unwrap();
        db.history_hydration(
            "user:42",
            "target:room:2",
            &tinkle_sdk_storage::CacheOps {
                dialogs: vec![placeholder],
                ..Default::default()
            },
            &proof,
        )
        .unwrap();
        assert!(!db
            .list_dialogs("user:42", 8)
            .unwrap()
            .iter()
            .any(|d| d.peer_id == 2));
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.UnreadMentionsChanged",
            p::UnreadMentionsChanged {
                target: room(2),
                thread_root_id: None,
            },
        )
        .await;
        let (next, ()) = tokio::join!(
            next_list(&c, &revisions),
            answer(&mut reads, page(&[2, 1], 16), None)
        );
        assert_eq!(next.chats[0].unread_mention_count, Some(15));
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.UnreadReactionsChanged",
            p::UnreadReactionsChanged {
                target: room(2),
                thread_root_id: None,
            },
        )
        .await;
        let (next, ()) = tokio::join!(
            next_list(&c, &revisions),
            answer(&mut reads, page(&[2, 1], 17), None)
        );
        assert_eq!(next.chats[0].top_message, 17);
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.ReadStateChanged",
            p::ReadStateChanged {
                target: room(2),
                scope: 1,
                max_message_id: 1,
                unread_count: Some(999),
                ..Default::default()
            },
        )
        .await;
        let (next, ()) = tokio::join!(
            next_list(&c, &revisions),
            answer(&mut reads, page(&[2, 1], 18), None)
        );
        assert_eq!(
            next.chats[0].unread_count, 18,
            "arrival order is not read authority"
        );
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.Update",
            p::Update {
                change: Some(p::update::Change::DialogChanged(p::DialogChanged {
                    target: room(1),
                })),
            },
        )
        .await;
        assert!(timeout(Duration::from_millis(350), revisions.next())
            .await
            .is_err());
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}
