use super::*;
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
        // A connected cache miss must not fetch the head or track the room.
        assert!(c.local_dialogs(42, 8).await.unwrap().is_empty());
        assert!(c
            .local_history(42, "target:room:1".into(), 1)
            .await
            .unwrap()
            .is_empty());
        let v = c.open_dialogs_view("user:42".into(), 8).await.unwrap();
        // Reproduce the explicit refresh which formerly pinned peer keys for the life of this reader.
        let (r, ()) = tokio::join!(v.refresh(), answer(&mut reads, page(&[1], 10), None));
        r.unwrap();
        assert_eq!(v.next().await.unwrap().unwrap().dialogs.len(), 1);
        c.messages()
            .mark_history_read(p::MarkHistoryReadRequest {
                target: room(1),
                max_id: 10,
            })
            .await
            .unwrap();
        // Only the classic pull below should consume the pending re-read demand.
        let cached = c.local_dialogs(42, 8).await.unwrap();
        assert_eq!(cached.len(), 1);
        assert_eq!(
            (cached[0].target_key.as_str(), cached[0].top_message),
            ("target:room:1", 10)
        );
        assert!(reads.try_recv().is_err());
        let (next, ()) = tokio::join!(v.next(), answer(&mut reads, page(&[2, 1], 11), None));
        let reset = next.unwrap().unwrap();
        assert_eq!(
            reset.dialogs.iter().map(|r| r.peer_id).collect::<Vec<_>>(),
            [2, 1]
        );
        assert!(reset.dialogs[0].pinned);
        assert_eq!(reset.dialogs[1].unread_count, 11);
        assert_eq!(reset.dialogs[1].read_inbox_max_id, 10);
        assert_eq!(
            (
                reset.dialogs[1].space_id,
                reset.dialogs[1].unread_mention_count,
                reset.dialogs[1].unread_reaction_count
            ),
            (11, Some(10), Some(0))
        );
        assert!(reset.messages.iter().all(|m| m.text == "preview 11"));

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
        let (next, ()) = tokio::join!(v.next(), async {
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
        let reset = next.unwrap().unwrap();
        assert_eq!(
            reset.dialogs.iter().map(|r| r.peer_id).collect::<Vec<_>>(),
            [1, 3]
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
        let (next, ()) = tokio::join!(v.next(), async {
            let (_, stale) = reads.recv().await.unwrap();
            push(
                &h.host,
                "type.googleapis.com/tinkle.v1.MessageAdded",
                p::MessageAdded {
                    message: Some(page(&[1], 14).messages.remove(0)),
                },
            )
            .await;
            // Same ordered notification pump: seeing this marker proves the preceding hint
            // arrived *during* the read, without a sleep or a second interactive mutation.
            push(
                &h.host,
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
            stale.send(page(&[19], 1)).unwrap();
            answer(&mut reads, page(&[2, 3, 1], 14), None).await;
        });
        assert!(db
            .own_dialog_proto("user:42", "room", 19)
            .unwrap()
            .is_none());
        assert_eq!(next.unwrap().unwrap().dialogs[0].top_message, 14);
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
            let (next, ()) = tokio::join!(v.next(), async {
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
            assert_eq!(next.unwrap().unwrap().dialogs.len(), ids.len());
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
        let (next, ()) = tokio::join!(v.next(), answer(&mut reads, page(&[2, 1], 16), None));
        assert_eq!(
            next.unwrap().unwrap().dialogs[0].unread_mention_count,
            Some(15)
        );
        push(
            &h.host,
            "type.googleapis.com/tinkle.v1.UnreadReactionsChanged",
            p::UnreadReactionsChanged {
                target: room(2),
                thread_root_id: None,
            },
        )
        .await;
        let (next, ()) = tokio::join!(v.next(), answer(&mut reads, page(&[2, 1], 17), None));
        assert_eq!(next.unwrap().unwrap().dialogs[0].top_message, 17);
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
        let (next, ()) = tokio::join!(v.next(), answer(&mut reads, page(&[2, 1], 18), None));
        assert_eq!(
            next.unwrap().unwrap().dialogs[0].unread_count,
            18,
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
        assert!(timeout(Duration::from_millis(350), v.next()).await.is_err());
        assert!(reads.try_recv().is_err());
        c.close().await;
        h.close().await;
    })
    .await
    .unwrap();
}
