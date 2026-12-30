//! Every pass uses a new encrypted Returning socket and reopens the same installation.
use super::*;
use crate::session_review_tests::review;
use p::{list_updates_response::Result as PageResult, update::Change};
use syntra_core::{
    proto::{rpc_result::Outcome, RpcError},
    ErrorCode,
};
use tinkle_sdk_schema::methods::{accountservice::GET_SESSIONS, messagesservice as rpc};
use tokio::sync::{oneshot, Barrier};
use PageResult::{CaughtUp, Complete, Partial, ResetRequired};

const OWNER: &str = "user:42";
const ROOM: i64 = 7;

struct Installation {
    handle: u8,
    path: std::path::PathBuf,
}

struct Peer(own_dialog_tests::Gateway);

impl Peer {
    async fn request(&mut self, method: &str, expected: impl Message) -> oneshot::Sender<Outcome> {
        let (req, reply) = self.0.next().await;
        assert_eq!(req.method, method);
        assert!(
            req.payload == expected.encode_to_vec(),
            "wrong {method} request"
        );
        reply
    }

    async fn cut(&mut self, state: &p::UpdateState) {
        let reply = self
            .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await;
        send(
            reply,
            p::GetUpdateStateResponse {
                state: Some(state.clone()),
            },
        );
    }

    async fn dialogs(&mut self) -> oneshot::Sender<Outcome> {
        self.0.dialogs(None).await
    }

    async fn poll(&mut self, after: &p::UpdateState) -> oneshot::Sender<Outcome> {
        self.request(
            LIST_UPDATES,
            p::ListUpdatesRequest {
                after_checkpoint: after.checkpoint.clone(),
                limit: LIMIT,
            },
        )
        .await
    }

    async fn page(&mut self, after: &p::UpdateState, result: PageResult) {
        send(
            self.poll(after).await,
            p::ListUpdatesResponse {
                result: Some(result),
            },
        );
    }

    async fn unavailable(&mut self, after: &p::UpdateState) {
        self.poll(after)
            .await
            .send(Outcome::Error(RpcError {
                code: ErrorCode::Unavailable as i32,
                message: "retry".into(),
            }))
            .unwrap();
    }
}

fn send(reply: oneshot::Sender<Outcome>, response: impl Message) {
    reply
        .send(Outcome::Payload(response.encode_to_vec()))
        .unwrap();
}

fn batch(next: &p::UpdateState, changes: Vec<Change>) -> p::UpdateBatch {
    p::UpdateBatch {
        updates: changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect(),
        next_state: Some(next.clone()),
    }
}

impl Installation {
    fn state(&self, name: &str) -> p::UpdateState {
        p::UpdateState {
            checkpoint: [&[0xff, self.handle, 0][..], name.as_bytes()]
                .concat()
                .into(),
        }
    }

    fn open(&self) -> Storage {
        Storage::open(self.path.to_str().unwrap()).unwrap()
    }

    fn check(&self, state: &p::UpdateState, pending: Pending, partial: bool) {
        let sql = rusqlite::Connection::open(&self.path).unwrap();
        let matches: bool = sql
            .query_row(
                "SELECT checkpoint=? AND pending=? AND partial=?
             FROM recipient_updates_v1 WHERE principal=?",
                rusqlite::params![state.checkpoint.as_ref(), pending as i64, partial, OWNER],
                |row| row.get(0),
            )
            .unwrap();
        assert!(matches, "wrong durable recovery boundary");
    }

    async fn pass(&self, expected: Status, serve: impl AsyncFnOnce(&mut Peer)) {
        let session_id = format!("12345678-1234-4234-8234-{:012x}", self.handle);
        let sessions = p::GetSessionsResponse {
            sessions: vec![p::Session {
                id: session_id.clone(),
                current: true,
                ..Default::default()
            }],
        }
        .encode_to_vec();
        let connect = own_dialog_tests::connected_with_replies(
            Arc::new(self.open()),
            self.handle,
            move |r| {
                if r.method == GET_SESSIONS {
                    Some(sessions.clone())
                } else {
                    empty_inventory_reply(&r.method, &r.payload)
                }
            },
        );
        let (client, gateway) = timeout(PAGE_TIME, connect).await.unwrap();
        let mut peer = Peer(gateway);
        let subscription = client.subscribe_session_state().await.unwrap();
        let sessions = review(&subscription).await.sessions.unwrap();
        assert!(matches!(&*sessions, [s] if s.current && s.id == session_id));
        subscription.stop();
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = reader.live_mgr().await.unwrap();
        let mut status = mgr.cloud_status.subscribe();
        let result = timeout(PAGE_TIME, async {
            let pass = Box::pin(reader.cloud_pass(&mgr, OWNER.into(), (0, 0)));
            if expected == Status::CatchingUp {
                let (result, ()) = tokio::join!(pass, serve(&mut peer));
                result.unwrap();
            } else {
                tokio::select! {
                    result = pass => panic!("premature end of pass: {result:?}"),
                    _ = async {
                        serve(&mut peer).await;
                        drop(status.wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed)).await.unwrap());
                    } => {}
                }
            }
            status.borrow().status
        }).await;
        peer.0.close(client).await;
        assert_eq!(result.unwrap(), expected);
    }
}

#[tokio::test]
async fn withdrawal_and_reset_rebuild_before_retrying_a_prohibited_page() {
    let dir = tempfile::tempdir().unwrap();
    let device = Installation {
        handle: 8,
        path: dir.path().join("recipient.sqlite"),
    };
    let [cut, filtered, ready, removed, reset, covered, refused, resumed] = [
        "cut", "filtered", "ready", "removed", "reset", "covered", "refused", "resumed",
    ]
    .map(|name| device.state(name));
    device
        .pass(Status::CaughtUp, async |s| {
            s.cut(&cut).await;
            send(s.dialogs().await, p::GetDialogsResponse::default());
            s.page(&cut, Partial(batch(&filtered, vec![]))).await;
            s.page(&filtered, CaughtUp(ready.clone())).await;
        })
        .await;
    device.check(&ready, Pending::None, false);
    seed(&device, p::ChatType::Group);
    device
        .pass(Status::CaughtUp, async |s| {
            s.page(&ready, Complete(batch(&removed, vec![withdrawal()])))
                .await;
        })
        .await;
    device.check(&removed, Pending::None, false);
    assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_none());

    device
        .pass(Status::CatchingUp, async |s| {
            s.page(
                &removed,
                ResetRequired(p::UpdateResetRequired {
                    baseline: Some(reset.clone()),
                }),
            )
            .await;
        })
        .await;
    device.check(&reset, Pending::Build, false);
    device
        .pass(Status::CaughtUp, async |s| {
            send(s.dialogs().await, p::GetDialogsResponse::default());
            s.page(&reset, CaughtUp(covered.clone())).await;
        })
        .await;
    device.check(&covered, Pending::None, false);
    device
        .pass(Status::Failed, async |s| {
            let typing = Change::TypingChanged(p::TypingChanged {
                target: target(),
                actor_id: 2,
                action: p::TypingAction::RecordAudio as i32,
                expires_at: Some((std::time::SystemTime::now() + Duration::from_secs(5)).into()),
                thread_root_id: None,
            });
            s.page(&covered, Complete(batch(&refused, vec![typing])))
                .await;
        })
        .await;
    device.check(&covered, Pending::None, false);
    device
        .pass(Status::CaughtUp, async |s| {
            s.page(&covered, CaughtUp(resumed.clone())).await;
        })
        .await;
    device.check(&resumed, Pending::None, false);
    assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_none());
}

fn seed(device: &Installation, kind: p::ChatType) {
    let row = crate::cache_projector::encode_chat_row(&p::Chat {
        chat_id: ROOM,
        chat_type: kind as i32,
        title: "cached".into(),
        ..Default::default()
    })
    .unwrap();
    device.open().upsert_chat(OWNER, &row).unwrap();
}

fn withdrawal() -> Change {
    Change::ChatRemoved(p::ChatRemoved { chat_id: ROOM })
}

#[tokio::test]
async fn interrupted_channel_withdrawal_resumes_each_installations_partial_round() {
    let dir = tempfile::tempdir().unwrap();
    let recover = async |handle| {
        let device = Installation {
            handle,
            path: dir.path().join(format!("channel-{handle}")),
        };
        let [cut, initial, filtered, interrupted, tail, append] = [
            "cut",
            "initial",
            "filtered",
            "interrupted",
            "tail",
            "append",
        ]
        .map(|name| device.state(name));
        device
            .pass(Status::CaughtUp, async |s| {
                s.cut(&cut).await;
                send(s.dialogs().await, p::GetDialogsResponse::default());
                s.page(&cut, CaughtUp(initial.clone())).await;
            })
            .await;
        device.check(&initial, Pending::None, false);
        seed(&device, p::ChatType::Channel);
        for _ in 0..2 {
            device
                .pass(Status::Failed, async |s| s.unavailable(&initial).await)
                .await;
            device.check(&initial, Pending::None, false);
            assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_some());
        }
        device
            .pass(Status::Failed, async |s| {
                s.page(&initial, Partial(batch(&filtered, vec![]))).await;
                s.page(&filtered, Partial(batch(&interrupted, vec![withdrawal()])))
                    .await;
                s.unavailable(&interrupted).await;
            })
            .await;
        device.check(&interrupted, Pending::None, true);
        assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_none());
        // The unfinished round precludes list reuse but does not permit a fresh cut.
        device
            .pass(Status::CaughtUp, async |s| {
                send(s.dialogs().await, p::GetDialogsResponse::default());
                s.page(&interrupted, CaughtUp(tail.clone())).await;
            })
            .await;
        device.check(&tail, Pending::None, false);
        assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_none());
        for (after, next) in [(&tail, &append), (&append, &append)] {
            device
                .pass(Status::CaughtUp, async |s| {
                    s.page(after, CaughtUp(next.clone())).await
                })
                .await;
            device.check(next, Pending::None, false);
            assert!(device.open().get_chat(OWNER, ROOM).unwrap().is_none());
        }
    };
    tokio::join!(Box::pin(recover(8)), Box::pin(recover(9)));
}

fn group(title: &str) -> p::Chat {
    p::Chat {
        chat_id: ROOM,
        chat_type: p::ChatType::Group as i32,
        owner_id: 2,
        participants_count: 2,
        title: title.into(),
        ..Default::default()
    }
}

fn target() -> Option<p::Target> {
    Some(p::Target {
        kind: Some(p::target::Kind::ChatId(ROOM)),
    })
}

async fn group_scan(
    s: &mut Peer,
    chat: &p::Chat,
    barrier: Option<&Barrier>,
    repair: Option<&p::UpdateState>,
) {
    let list = s.dialogs().await;
    if let Some(barrier) = barrier {
        barrier.wait().await;
    }
    send(
        list,
        p::GetDialogsResponse {
            dialogs: vec![p::Dialog {
                target: target(),
                unread_mention_count: Some(0),
                unread_reaction_count: Some(0),
                ..Default::default()
            }],
            chats: vec![chat.clone()],
            ..Default::default()
        },
    );
    let journal = s
        .request(
            rpc::LIST_MESSAGE_CHANGES,
            p::ListMessageChangesRequest {
                target: target(),
                after_accept_seq: 0,
                limit: tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,
            },
        )
        .await;
    send(
        journal,
        p::ListMessageChangesResponse {
            more_available: Some(false),
            ..Default::default()
        },
    );
    if let Some(state) = repair {
        s.page(state, CaughtUp(state.clone())).await;
    }
    let history = s
        .request(
            rpc::GET_HISTORY,
            p::GetHistoryRequest {
                target: target(),
                limit: 100,
                ..Default::default()
            },
        )
        .await;
    send(
        history,
        p::GetHistoryResponse {
            more_available: Some(false),
            ..Default::default()
        },
    );
}

#[tokio::test]
async fn membership_loss_fences_a_late_success_and_rejoin_requires_exact_read_then_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let together = Barrier::new(2);
    let recover = async |handle| {
        let device = Installation {
            handle,
            path: dir.path().join(format!("group-{handle}")),
        };
        let [cut, member, lost, rejoined] =
            ["cut", "member", "lost", "rejoined"].map(|name| device.state(name));
        let original = group("Original group");
        let restored = group("Restored group");
        let check = |state, pending, chat: Option<&p::Chat>, dialog| {
            device.check(state, pending, false);
            let db = device.open();
            let actual = db
                .get_chat(OWNER, ROOM)
                .unwrap()
                .map(|row| p::Chat::decode(&*row.proto).unwrap());
            assert_eq!(actual.as_ref(), chat);
            assert_eq!(
                db.own_dialog_proto(OWNER, "room", ROOM).unwrap().is_some(),
                dialog
            );
        };
        device
            .pass(Status::CaughtUp, async |s| {
                s.cut(&cut).await;
                group_scan(s, &original, Some(&together), None).await;
                s.page(&cut, CaughtUp(member.clone())).await;
            })
            .await;
        check(&member, Pending::None, Some(&original), true);
        device
            .pass(Status::Failed, async |s| s.unavailable(&member).await)
            .await;
        check(&member, Pending::None, Some(&original), true);
        let addition = Change::ChatAdded(p::ChatAdded {
            chat: Some(original.clone()),
        });
        let placement = Change::DialogChanged(p::DialogChanged { target: target() });
        let page = |next: &p::UpdateState| {
            Complete(batch(next, vec![addition.clone(), placement.clone()]))
        };
        device
            .pass(Status::Failed, async |old| {
                // A newer socket takes ownership of the same cache while this poll is in flight.
                let held = old.poll(&member).await;
                let stale = page(&device.state("stale"));
                Box::pin(device.pass(Status::CatchingUp, async |s| {
                    let removed = Change::DialogRemoved(p::DialogRemoved { target: target() });
                    s.page(&member, Complete(batch(&lost, vec![withdrawal(), removed])))
                        .await;
                    send(s.dialogs().await, p::GetDialogsResponse::default());
                }))
                .await;
                check(&lost, Pending::Refresh, None, false);
                Box::pin(device.pass(Status::CaughtUp, async |s| {
                    send(s.dialogs().await, p::GetDialogsResponse::default());
                    s.page(&lost, CaughtUp(lost.clone())).await;
                }))
                .await;
                check(&lost, Pending::None, None, false);
                send(
                    held,
                    p::ListUpdatesResponse {
                        result: Some(stale),
                    },
                );
            })
            .await;
        check(&lost, Pending::None, None, false);
        device
            .pass(Status::CatchingUp, async |s| {
                send(s.dialogs().await, p::GetDialogsResponse::default());
                s.page(&lost, page(&rejoined)).await;
                let req = p::GetChatsRequest {
                    chat_ids: vec![ROOM],
                };
                let exact = s.request(rpc::GET_CHATS, req).await;
                check(&lost, Pending::None, None, false);
                send(
                    exact,
                    p::GetChatsResponse {
                        chats: vec![restored.clone()],
                    },
                );
            })
            .await;
        check(&rejoined, Pending::Refresh, Some(&restored), false);
        device
            .pass(Status::CaughtUp, async |s| {
                group_scan(s, &restored, None, Some(&rejoined)).await;
                s.page(&rejoined, CaughtUp(rejoined.clone())).await;
            })
            .await;
        check(&rejoined, Pending::None, Some(&restored), true);
        device
            .pass(Status::CaughtUp, async |s| {
                s.page(&rejoined, CaughtUp(rejoined.clone())).await;
            })
            .await;
        check(&rejoined, Pending::None, Some(&restored), true);
    };
    tokio::join!(Box::pin(recover(8)), Box::pin(recover(9)));
}
