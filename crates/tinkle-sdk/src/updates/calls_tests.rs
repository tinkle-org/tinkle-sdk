use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::{call_reference::Kind, update::Change};
use syntra_core::proto::rpc_result::Outcome;
use tinkle_sdk_schema::methods::callsservice as rpc;
use tinkle_sdk_storage::updates::calls::{Resource, Scope};

#[path = "calls_tests/pages.rs"]
mod pages;
#[path = "calls_tests/recovery.rs"]
mod recovery;

pub(super) fn empty_lists(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
    match method {
        rpc::LIST_CALL_HISTORY if bytes == history_request().encode_to_vec() => Some(Vec::new()),
        rpc::LIST_ACTIVE_CALLS if bytes.is_empty() => Some(Vec::new()),
        _ => None,
    }
}

async fn start(db: Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: "user:42".into(),
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
        id: 9,
    };
    pass.begin(&db).unwrap();
    if reader.position(&pass).await.unwrap().checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn at(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}

fn direct() -> p::Call {
    p::Call {
        call_id: 7,
        caller_id: 3,
        callee_id: 42,
        requested_media: 2,
        profile: 1,
        created_at: at(100),
        revision: 4,
        state: Some(p::call::State::Active(p::CallActive {
            started_at: at(105),
        })),
        ..Default::default()
    }
}

fn group() -> p::GroupCall {
    p::GroupCall {
        group_call_id: 7,
        target: Some(p::RoomQueryTarget {
            room: Some(p::room_query_target::Room::ChatId(3)),
        }),
        title: "private room".into(),
        settings: Some(p::GroupCallSettings {
            allow_presentation: true,
            join_as_listener: true,
        }),
        creator_user_id: 3,
        revision: 5,
        participants_revision: 21,
        participant_count: 1,
        created_at: at(100),
        media_kind: 2,
        state: Some(p::group_call::State::StartedAt(at(101).unwrap())),
    }
}

fn invite() -> p::GroupCallInvitation {
    p::GroupCallInvitation {
        invitation_id: 8,
        group_call_id: 7,
        inviter_user_id: 3,
        invitee_user_id: 42,
        created_at: at(110),
        expires_at: at(200),
        revision: 2,
        state: 3,
    }
}

fn group_hint() -> p::Update {
    update(Change::GroupCallChanged(p::GroupCallChanged {
        group_call: Some(group()),
    }))
}

fn access() -> p::Update {
    update(Change::GroupCallAccessChanged(p::GroupCallAccessChanged {
        group_call_id: 7,
    }))
}

fn signal() -> p::Update {
    update(Change::CallSignalsAvailable(p::CallSignalsAvailable {
        call_id: 7,
        generation: 4,
    }))
}

fn refresh() -> p::Update {
    update(Change::CallConnectionRefreshRequired(
        p::CallConnectionRefreshRequired {
            call_id: 7,
            generation: 9,
        },
    ))
}

fn changed() -> p::Update {
    update(Change::CallHistoryChanged(p::CallHistoryChanged {}))
}

fn reference(kind: Kind) -> Option<p::CallReference> {
    Some(p::CallReference { kind: Some(kind) })
}

fn mixed() -> Vec<p::Update> {
    let mut ringing = direct();
    ringing.revision = 1;
    ringing.state = Some(p::call::State::Ringing(p::CallRinging {
        expires_at: at(120),
        received_at: None,
    }));
    vec![
        update(Change::CallChanged(p::CallChanged {
            call: Some(ringing),
        })),
        group_hint(),
        update(Change::GroupCallParticipantsChanged(
            p::GroupCallParticipantsChanged {
                group_call_id: 7,
                participants_revision: 20,
            },
        )),
        update(Change::GroupCallInvitationChanged(
            p::GroupCallInvitationChanged {
                invitation: Some(invite()),
            },
        )),
        update(Change::GroupCallStartReminderChanged(
            p::GroupCallStartReminderChanged {
                group_call_id: 7,
                revision: 9,
            },
        )),
        update(Change::CallPresentationChanged(
            p::CallPresentationChanged {
                call: reference(Kind::GroupCallId(7)),
                revision: 2,
            },
        )),
        changed(),
        changed(),
        update(Change::HistoryChanged(p::HistoryChanged {
            target: Some(parse_target_key("target:room:11").unwrap()),
        })),
    ]
}

#[tokio::test]
async fn live_and_reply_call_changes_wake_only_their_readers_without_advancing_replay() {
    use crate::call_updates::Scope as Watch;
    for live in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(db).await;
        let generation = client.session_generation().unwrap();
        let visibility = &generation.call_visibility;
        let unrelated = visibility.watch_group(8);
        let mut tags = Vec::new();
        for entry in mixed().into_iter().take(7).chain([access()]) {
            let bytes = entry.encode_to_vec();
            let (tag, _) = prost::encoding::decode_key(&mut bytes.as_slice()).unwrap();
            tags.push(tag);
            let before = (visibility.list_epoch(), visibility.group_epoch());
            let group = visibility.watch_group(7);
            let history = visibility.watch(Watch::History);
            let shares = visibility.watch(Watch::Shares(Kind::GroupCallId(7)));
            if live {
                server.notify_call(&entry).await;
            } else {
                let request = p::EndCallRequest { call_id: 19 };
                let response = p::EndCallResponse {
                    updates: vec![entry],
                };
                let calls = client.calls();
                let (receipt, ()) = tokio::join!(
                    calls.end_call(request),
                    reply(&mut server, rpc::END_CALL, request, response)
                );
                assert!(receipt.unwrap().updates.is_empty());
            }
            assert!(matches!(
                timeout(PAGE_TIME, client.next_event()).await.unwrap(),
                Some(crate::SyncEvent::CallsChanged)
            ));
            assert_eq!(visibility.list_epoch() > before.0, matches!(tag, 57 | 65));
            assert_eq!(
                visibility.group_epoch() > before.1,
                matches!(tag, 60..=63 | 66)
            );
            assert_eq!(group.check().is_err(), tag == 66);
            assert_eq!(history.check().is_err(), tag == 65);
            assert_eq!(shares.check().is_err(), matches!(tag, 64 | 66));
            unrelated.check().unwrap();
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
        }
        assert_eq!(tags, [57, 60, 61, 62, 63, 64, 65, 66]);
        server.close(client).await;
    }
}

async fn reply(server: &mut Gateway, method: &str, request: impl Message, response: impl Message) {
    server
        .request(method, request)
        .await
        .send(Outcome::Payload(response.encode_to_vec()))
        .unwrap();
}

fn lookup() -> p::GetGroupCallRequest {
    p::GetGroupCallRequest { group_call_id: 7 }
}

pub(super) fn current() -> p::GetGroupCallResponse {
    p::GetGroupCallResponse {
        group_call: Some(group()),
        start_reminder_revision: 10,
        ..Default::default()
    }
}

fn history_request() -> p::ListCallHistoryRequest {
    p::ListCallHistoryRequest {
        page_size: Some(100),
        page_token: None,
    }
}

async fn roster_and_shares(server: &mut Gateway) {
    roster(server).await;
    let call = reference(Kind::GroupCallId(7));
    let request = p::ListCallPresentationsRequest { call };
    let shares = p::ListCallPresentationsResponse {
        revision: u64::MAX,
        presentations: vec![p::CallPresentation {
            call,
            presentation_id: "01234567-8901-7abc-8def-012345678901".into(),
            presenter_user_id: 3,
            participant_id: Some(13),
            started_at: at(104),
        }],
    };
    reply(server, rpc::LIST_CALL_PRESENTATIONS, request, shares).await;
}

async fn roster(server: &mut Gateway) {
    let request = p::ListGroupCallParticipantsRequest {
        group_call_id: 7,
        page_size: 100,
        page_token: String::new(),
    };
    let roster = p::ListGroupCallParticipantsResponse {
        participants_revision: 21,
        participants: vec![p::GroupCallParticipant {
            group_call_id: 7,
            participant_id: 13,
            user_id: 3,
            role: 4,
            restrictions: Some(Default::default()),
            revision: 1,
            joined_at: at(102),
            ..Default::default()
        }],
        ..Default::default()
    };
    reply(server, rpc::LIST_GROUP_CALL_PARTICIPANTS, request, roster).await;
}

async fn mixed_reads(server: &mut Gateway) {
    server.page(b"cut", b"next", mixed()).await;
    call_reads(server).await;
}

async fn call_reads(server: &mut Gateway) {
    let request = p::GetCallRequest {
        selector: Some(p::get_call_request::Selector::CallId(7)),
    };
    let result = p::GetCallResponse {
        call: Some(direct()),
    };
    reply(server, rpc::GET_CALL, request, result).await;
    reply(server, rpc::GET_GROUP_CALL, lookup(), current()).await;
    roster_and_shares(server).await;
    invitations(server).await;
    history(server).await;
}

async fn invitations(server: &mut Gateway) {
    let request = p::ListGroupCallInvitationsRequest {
        page_size: 100,
        page_token: String::new(),
    };
    let inbox = p::ListGroupCallInvitationsResponse {
        invitations: vec![invite()],
        revision: 30,
        ..Default::default()
    };
    reply(server, rpc::LIST_GROUP_CALL_INVITATIONS, request, inbox).await;
}

async fn history(server: &mut Gateway) {
    let history = p::ListCallHistoryResponse {
        entries: vec![p::CallHistoryEntry {
            call: reference(Kind::CallId(9)),
            target: Some(parse_target_key("target:user:3").unwrap()),
            direction: 1,
            media_kind: 1,
            created_at: at(1),
            ended: Some(p::CallEnded {
                reason: 1,
                ended_at: at(50),
                duration_seconds: Some(3),
            }),
        }],
        next_page_token: None,
    };
    reply(server, rpc::LIST_CALL_HISTORY, history_request(), history).await;
}

fn evidence(sql: &rusqlite::Connection) -> Vec<(i64, i64, u64, u32)> {
    let query = "SELECT family,kind,revision,value FROM recipient_calls_v1
        WHERE principal='user:42' AND value IS NOT NULL ORDER BY family,kind";
    sql.prepare(query)
        .unwrap()
        .query_map([], |r| {
            let revision = u64::from_be_bytes(r.get(2)?);
            Ok((r.get(0)?, r.get(1)?, revision, r.get(3)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn mixed_calls_rollback_retry_reopen_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    for fail in [true, false] {
        let db = open();
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let sql = rusqlite::Connection::open(&path).unwrap();
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
        assert!(pos.targets(&db).unwrap().is_empty());
        if fail {
            fail_checkpoint(&sql);
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
        if fail {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            assert!(evidence(&sql).is_empty());
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            assert!(matches!(step, Ok(Step::Rescan)));
        }
        server.close(client).await;
    }
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(pos.targets(&db).unwrap(), ["target:room:11"]);
    assert_eq!(
        evidence(&sql),
        [
            (1, 1, 4, 3),
            (2, 1, 5, 2),
            (2, 2, 21, 1),
            (2, 3, 2, 3),
            (2, 4, 10, 0),
            (2, 5, u64::MAX, 1),
            (3, 1, 0, 1),
            (4, 1, 30, 0),
        ]
    );
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, false),
        server.page(b"next", b"blocked", vec![signal(), access()])
    );
    assert!(step.is_err());
    let unaffected = [(1, 1, 4, 3), (3, 1, 0, 1)];
    assert_eq!(evidence(&sql), unaffected);
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"next", b"late", vec![group_hint()]).await;
        let stale = p::GetGroupCallResponse {
            start_reminder_revision: 9,
            ..current()
        };
        reply(&mut server, rpc::GET_GROUP_CALL, lookup(), stale).await;
        roster_and_shares(&mut server).await;
        invitations(&mut server).await;
    });
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(evidence(&sql), unaffected);
    server.reset(&reader, &pass).await;
    assert!(evidence(&sql).is_empty());
    server.close(client).await;
}

#[tokio::test]
async fn reminder_after_start_repairs_previous_collections_without_join_or_capture() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
    assert!(matches!(step, Ok(Step::Rescan)));
    let sql = rusqlite::Connection::open(&path).unwrap();
    let reminder = update(Change::GroupCallStartReminderChanged(
        p::GroupCallStartReminderChanged {
            group_call_id: 7,
            revision: 11,
        },
    ));
    for fail in [true, false] {
        if fail {
            fail_checkpoint(&sql);
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
            server
                .page(b"next", b"reminder", vec![reminder.clone()])
                .await;
            reply(
                &mut server,
                rpc::GET_GROUP_CALL,
                lookup(),
                p::GetGroupCallResponse {
                    start_reminder_revision: 11,
                    ..current()
                },
            )
            .await;
            roster_and_shares(&mut server).await;
            invitations(&mut server).await;
        });
        let facts = evidence(&sql);
        if fail {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            assert!(!facts.iter().any(|v| v.0 == 2));
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            step.unwrap();
            assert!(facts.contains(&(2, 4, 11, 0)));
            assert!(facts.contains(&(2, 2, 21, 1)));
            assert!(facts.contains(&(2, 3, 2, 3)));
            assert!(facts.contains(&(2, 5, u64::MAX, 1)));
        }
    }
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"reminder".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn withdrawal_fences_held_read_even_on_blocked_page() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"late", vec![group_hint()]).await;
        let held = server.request(rpc::GET_GROUP_CALL, lookup()).await;
        let blocked = vec![p::Update::default(), access()];
        let (other, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"blocked", blocked)
        );
        assert!(other.is_err());
        held.send(Outcome::Payload(current().encode_to_vec()))
            .unwrap();
    });
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"cut", b"next", vec![access(), access()])
    );
    assert!(matches!(step, Ok(Step::Done)));
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn private_wakes_refuse_replay_across_reopen_without_signaling() {
    for wake in [signal(), refresh()] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let mut prior = None;
        for reopened in [false, true] {
            let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
            let (client, reader, pass, mut server) = start(db.clone()).await;
            let sql = rusqlite::Connection::open(&path).unwrap();
            let manager = client.live_mgr().await.unwrap();
            let inbox = manager.calls.as_ref().unwrap();
            let epoch = client.reconcile_epoch();
            let revision = client.session_generation().unwrap().source_revision;
            assert!(inbox.current(epoch, revision));
            assert!(futures_util::poll!(Box::pin(inbox.changed.notified())).is_pending());

            if !reopened {
                let (step, ()) =
                    tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
                assert!(matches!(step, Ok(Step::Rescan)));
                prior = Some(reader.position(&pass).await.unwrap().config_revision());
            }
            let unaffected = [(1, 1, 4, 3), (3, 1, 0, 1)];
            let before = evidence(&sql);
            if reopened {
                assert_eq!(before, unaffected);
            } else {
                assert_eq!(before.iter().filter(|r| r.0 == 2).count(), 5);
            }

            // Only ListUpdates is expected. Gateway checks each request and the empty queue at close.
            for entries in [vec![wake.clone()], vec![wake.clone(), wake.clone()]] {
                let (step, ()) = tokio::join!(
                    reader.update_step(&pass, false),
                    server.page(b"next", b"blocked", entries)
                );
                assert!(matches!(step, Err(TinkleError::Codec(_))));
                assert_eq!(evidence(&sql), before);
            }
            let request = p::ListUpdatesRequest {
                after_checkpoint: b"next".as_slice().into(),
                limit: LIMIT,
            };
            let partial = p::UpdateBatch {
                updates: vec![wake.clone()],
                next_state: Some(p::UpdateState {
                    checkpoint: b"more".as_slice().into(),
                }),
            };
            let response = p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::Partial(partial)),
            };
            let (step, ()) = tokio::join!(
                reader.update_step(&pass, false),
                reply(&mut server, LIST_UPDATES, request, response)
            );
            assert!(matches!(step, Err(TinkleError::Codec(_))));
            assert_eq!(evidence(&sql), before);
            // Prove the withdrawal independently of the same-scope positive hint.
            for entries in [
                vec![wake.clone(), access()],
                vec![access(), wake.clone()],
                vec![group_hint(), wake.clone(), access()],
                vec![access(), group_hint()],
                vec![group_hint(), access()],
            ] {
                let (step, ()) = tokio::join!(
                    reader.update_step(&pass, false),
                    server.page(b"next", b"blocked", entries)
                );
                assert!(matches!(step, Err(TinkleError::Codec(_))));
                assert_eq!(evidence(&sql), unaffected);
            }
            let pos = reader.position(&pass).await.unwrap();
            assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
            assert_eq!(Some(pos.config_revision()), prior);
            assert!(pos.pending() == Pending::Refresh && !pos.partial());
            assert_eq!(pos.targets(&db).unwrap(), ["target:room:11"]);
            assert!(futures_util::poll!(Box::pin(inbox.changed.notified())).is_pending());

            // A genuine live wake works only for the active inbox, never after retirement.
            inbox.apply(std::slice::from_ref(&wake), epoch, revision);
            assert!(futures_util::poll!(Box::pin(inbox.changed.notified())).is_ready());
            server.close(client).await;
            assert!(!inbox.current(epoch, revision));
            inbox.apply(std::slice::from_ref(&wake), epoch, revision);
            assert!(futures_util::poll!(Box::pin(inbox.changed.notified())).is_pending());
        }
    }
}

#[tokio::test]
async fn private_wakes_bad_scope_and_incomplete_reads_never_advance() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let foreign = Change::GroupCallInvitationChanged(p::GroupCallInvitationChanged {
        invitation: Some(p::GroupCallInvitation {
            invitee_user_id: 41,
            ..invite()
        }),
    });
    for bad in [signal(), refresh(), update(foreign), access()] {
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![group_hint(), bad])
        );
        assert!(step.is_err());
    }
    for bad in [
        p::GroupCall {
            revision: 4,
            ..group()
        },
        p::GroupCall {
            group_call_id: 9,
            ..group()
        },
        p::GroupCall {
            title: "x".repeat(129),
            ..group()
        },
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![group_hint()]).await;
            let result = p::GetGroupCallResponse {
                group_call: Some(bad),
                ..current()
            };
            reply(&mut server, rpc::GET_GROUP_CALL, lookup(), result).await;
        });
        assert!(step.is_err());
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![changed()]).await;
        let partial = p::ListCallHistoryResponse {
            next_page_token: Some("more".into()),
            entries: vec![],
        };
        reply(
            &mut server,
            rpc::LIST_CALL_HISTORY,
            history_request(),
            partial,
        )
        .await;
    });
    assert!(step.is_err());
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn denied_refresh_withholds_previous_group_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"one", vec![group_hint()]).await;
        reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"one", b"next", vec![group_hint()]).await;
        deny(server.request(rpc::GET_GROUP_CALL, lookup()).await);
    });
    assert!(step.is_err());
    assert!(client.session_state.denied());
    server.close(client).await;
    drop((reader, db));
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let pos = pass.position(&db, &deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"one".as_slice()));
    assert!(evidence(&rusqlite::Connection::open(&path).unwrap()).is_empty());
}
