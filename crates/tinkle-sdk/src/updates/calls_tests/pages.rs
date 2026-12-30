use super::*;

fn hints() -> Vec<p::Update> {
    vec![
        update(Change::GroupCallParticipantsChanged(
            p::GroupCallParticipantsChanged {
                group_call_id: 7,
                participants_revision: 21,
            },
        )),
        update(Change::GroupCallInvitationChanged(
            p::GroupCallInvitationChanged {
                invitation: Some(invite()),
            },
        )),
    ]
}

fn roster_request(token: &str) -> p::ListGroupCallParticipantsRequest {
    p::ListGroupCallParticipantsRequest {
        group_call_id: 7,
        page_size: 100,
        page_token: token.into(),
    }
}

fn inbox_request(token: &str) -> p::ListGroupCallInvitationsRequest {
    p::ListGroupCallInvitationsRequest {
        page_size: 100,
        page_token: token.into(),
    }
}

fn participant(id: i64) -> p::GroupCallParticipant {
    p::GroupCallParticipant {
        group_call_id: 7,
        participant_id: id,
        user_id: id,
        role: 2,
        restrictions: Some(Default::default()),
        revision: 1,
        joined_at: at(102),
        ..Default::default()
    }
}

fn roster_tail() -> p::ListGroupCallParticipantsResponse {
    p::ListGroupCallParticipantsResponse {
        participants_revision: 21,
        participants: vec![participant(14)],
        ..Default::default()
    }
}

fn inbox_tail() -> p::ListGroupCallInvitationsResponse {
    p::ListGroupCallInvitationsResponse {
        revision: 30,
        invitations: vec![invite()],
        ..Default::default()
    }
}

async fn first(server: &mut Gateway) {
    reply(
        server,
        rpc::GET_GROUP_CALL,
        lookup(),
        p::GetGroupCallResponse {
            group_call: Some(p::GroupCall {
                participant_count: 2,
                ..group()
            }),
            ..current()
        },
    )
    .await;
    reply(
        server,
        rpc::LIST_GROUP_CALL_PARTICIPANTS,
        roster_request(""),
        p::ListGroupCallParticipantsResponse {
            participants: vec![participant(13)],
            next_page_token: "roster".into(),
            ..roster_tail()
        },
    )
    .await;
}

async fn middle(server: &mut Gateway) {
    reply(
        server,
        rpc::LIST_GROUP_CALL_PARTICIPANTS,
        roster_request("roster"),
        roster_tail(),
    )
    .await;
    reply(
        server,
        rpc::LIST_GROUP_CALL_INVITATIONS,
        inbox_request(""),
        p::ListGroupCallInvitationsResponse {
            invitations: vec![p::GroupCallInvitation {
                invitation_id: 9,
                ..invite()
            }],
            next_page_token: "inbox".into(),
            ..inbox_tail()
        },
    )
    .await;
}

async fn visible(reader: &Client, complete: bool) {
    for (resource, value) in [
        (Resource::Snapshot, (5, 2)),
        (Resource::Roster, (21, 2)),
        (Resource::Invitation(8), (2, 3)),
        (Resource::Invitation(9), (2, 3)),
    ] {
        assert_eq!(
            calls::local(reader, Scope::Group(7), resource)
                .await
                .unwrap(),
            complete.then_some(value)
        );
    }
}

#[tokio::test]
async fn full_pages_and_short_tails_use_one_revision_and_one_digest() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let old = reader.position(&pass).await.unwrap();
    for (after, next, split) in [
        (b"cut".as_slice(), b"full".as_slice(), 100),
        (b"full", b"next", 1),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(after, next, hints()).await;
            reply(
                &mut server,
                rpc::GET_GROUP_CALL,
                lookup(),
                p::GetGroupCallResponse {
                    group_call: Some(p::GroupCall {
                        participant_count: 101,
                        ..group()
                    }),
                    ..current()
                },
            )
            .await;
            for (token, next, range) in [("", "more", 0..split), ("more", "", split..101)] {
                reply(
                    &mut server,
                    rpc::LIST_GROUP_CALL_PARTICIPANTS,
                    roster_request(token),
                    p::ListGroupCallParticipantsResponse {
                        participants: range.map(|i| participant(13 + i)).collect(),
                        next_page_token: next.into(),
                        participants_revision: 21,
                    },
                )
                .await;
            }
            for (token, next, range) in [("", "more", 0..split), ("more", "", split..101)] {
                reply(
                    &mut server,
                    rpc::LIST_GROUP_CALL_INVITATIONS,
                    inbox_request(token),
                    p::ListGroupCallInvitationsResponse {
                        invitations: range
                            .map(|i| p::GroupCallInvitation {
                                invitation_id: 108 - i,
                                ..invite()
                            })
                            .collect(),
                        next_page_token: next.into(),
                        revision: 30,
                    },
                )
                .await;
            }
        });
        step.unwrap();
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(
            pos.call_observation(&db, Scope::Group(7), Resource::Roster)
                .unwrap(),
            Some((21, 101))
        );
        assert_eq!(
            pos.call_observation(&db, Scope::Group(7), Resource::Invitation(8))
                .unwrap(),
            Some((2, 3))
        );
        assert!(old
            .call_observation(&db, Scope::Group(7), Resource::Roster)
            .is_err());
    }
    server.close(client).await;
}

#[tokio::test]
async fn held_roster_loses_access_before_inbox_and_endless_inbox_stops_at_budget() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"late", hints()).await;
        first(&mut server).await;
        let held = server
            .request(rpc::LIST_GROUP_CALL_PARTICIPANTS, roster_request("roster"))
            .await;
        let (access_step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"blocked", vec![access(), p::Update::default()])
        );
        assert!(access_step.is_err());
        held.send(Outcome::Payload(roster_tail().encode_to_vec()))
            .unwrap();
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"endless", hints()).await;
        first(&mut server).await;
        middle(&mut server).await;
        let mut token = String::from("inbox");
        for i in 1..10 {
            reply(
                &mut server,
                rpc::LIST_GROUP_CALL_INVITATIONS,
                inbox_request(&token),
                p::ListGroupCallInvitationsResponse {
                    invitations: vec![p::GroupCallInvitation {
                        invitation_id: 100 + i,
                        created_at: at(110 - i),
                        ..invite()
                    }],
                    next_page_token: i.to_string(),
                    revision: 30,
                },
            )
            .await;
            token = i.to_string();
        }
    });
    assert!(step.is_err());
    visible(&reader, false).await;
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn complete_collections_only_and_late_inbox_cannot_undo_withdrawal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    for (after, next, late) in [
        (b"cut".as_slice(), b"next".as_slice(), false),
        (b"next", b"late", true),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(after, next, hints()).await;
            first(&mut server).await;
            middle(&mut server).await;
            let held = server
                .request(rpc::LIST_GROUP_CALL_INVITATIONS, inbox_request("inbox"))
                .await;
            visible(&reader, false).await;
            if late {
                let (access_step, ()) = tokio::join!(
                    reader.update_step(&pass, true),
                    server.page(after, b"withdrawn", vec![access()])
                );
                access_step.unwrap();
            }
            held.send(Outcome::Payload(inbox_tail().encode_to_vec()))
                .unwrap();
        });
        assert_eq!(step.is_err(), late);
        visible(&reader, !late).await;
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"withdrawn".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn corrupt_or_denied_second_page_never_releases_a_prefix() {
    for roster in [true, false] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let deployment = reader.recipient_deployment().await.unwrap();
        for case in 0..=6 {
            let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
                server.page(b"cut", b"bad", hints()).await;
                first(&mut server).await;
                let held = if roster {
                    server
                        .request(rpc::LIST_GROUP_CALL_PARTICIPANTS, roster_request("roster"))
                        .await
                } else {
                    middle(&mut server).await;
                    server
                        .request(rpc::LIST_GROUP_CALL_INVITATIONS, inbox_request("inbox"))
                        .await
                };
                if case == 6 {
                    deny(held);
                    return;
                }
                let bytes = if roster {
                    let mut page = roster_tail();
                    match case {
                        0 => page.participants_revision += 1,
                        1 => page.participants[0].user_id = 13,
                        2 => page.participants[0].participant_id = 12,
                        3 => page.participants[0].group_call_id = 8,
                        4 => page.next_page_token = "roster".into(),
                        _ => page.participants.clear(),
                    }
                    page.encode_to_vec()
                } else {
                    let mut page = inbox_tail();
                    match case {
                        0 => page.revision += 1,
                        1 => page.invitations[0].invitation_id = 9,
                        2 => page.invitations[0].created_at = at(111),
                        3 => page.invitations[0].invitee_user_id = 99,
                        4 => page.next_page_token = "inbox".into(),
                        _ => page.next_page_token = "x".repeat(1025),
                    }
                    page.encode_to_vec()
                };
                held.send(Outcome::Payload(bytes)).unwrap();
            });
            assert!(step.is_err());
            assert_eq!(
                pass.position(&db, &deployment).unwrap().checkpoint(),
                Some(b"cut".as_slice())
            );
            assert_eq!(
                db.recipient_call_observation(
                    &pass.principal,
                    pass.incarnation,
                    &deployment,
                    Scope::Group(7),
                    Resource::Snapshot
                )
                .unwrap(),
                None
            );
        }
        assert!(client.session_state.denied());
        server.close(client).await;
    }
}

async fn directs(server: &mut Gateway) {
    for call_id in 1..=32 {
        reply(
            server,
            rpc::GET_CALL,
            p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(call_id)),
            },
            p::GetCallResponse {
                call: Some(p::Call {
                    call_id,
                    ..direct()
                }),
            },
        )
        .await;
    }
}

#[tokio::test]
async fn reset_resumes_after_bounded_private_turn_and_releases_with_last_collection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reset");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let updates = (1..=32)
        .map(|call_id| {
            update(Change::CallChanged(p::CallChanged {
                call: Some(p::Call {
                    call_id,
                    ..direct()
                }),
            }))
        })
        .collect();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"direct", updates).await;
        directs(&mut server).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"direct", b"next", hints()).await;
        first(&mut server).await;
        middle(&mut server).await;
        reply(
            &mut server,
            rpc::LIST_GROUP_CALL_INVITATIONS,
            inbox_request("inbox"),
            inbox_tail(),
        )
        .await;
    });
    step.unwrap();
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    let dialogs = reader.call_generation.as_ref().unwrap().dialogs.revision();
    let (chunk, ()) = tokio::join!(
        calls::continue_build(&reader, &pass, pos, dialogs),
        directs(&mut server)
    );
    let (chunk, more) = chunk.unwrap();
    assert!(more);
    assert!(chunk.call_rebuild_more());
    assert!(chunk.commit(&db, Transition::Scanned, || true).is_err());
    assert!(evidence(&rusqlite::Connection::open(&path).unwrap()).is_empty());
    server.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, mut server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: pass.id + 1,
        ..pass
    };
    pass.begin(&db).unwrap();
    let mut wrong = reader.position(&pass).await.unwrap();
    assert!(wrong.call_rebuild_scopes(&db, &pass, "other").is_err());
    let mut wrong = reader.position(&pass).await.unwrap();
    let other = Pass {
        principal: "user:43".into(),
        ..pass.clone()
    };
    assert!(wrong.call_rebuild_scopes(&db, &other, &deployment).is_err());
    for commit in [false, true] {
        let pos = reader.position(&pass).await.unwrap();
        assert!(pos.checkpoint().is_none());
        let (rebuilt, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
            // No repeated direct reads, endpoint allocation or join.
            first(&mut server).await;
            middle(&mut server).await;
            reply(
                &mut server,
                rpc::LIST_GROUP_CALL_INVITATIONS,
                inbox_request("inbox"),
                inbox_tail(),
            )
            .await;
        });
        let rebuilt = rebuilt.unwrap();
        assert!(!rebuilt.call_rebuild_more());
        assert!(evidence(&rusqlite::Connection::open(&path).unwrap()).is_empty());
        assert_eq!(
            rebuilt.commit(&db, Transition::Scanned, || commit).is_ok(),
            commit
        );
        visible(&reader, commit).await;
        for id in [1, 32] {
            assert_eq!(
                calls::local(&reader, Scope::Direct(id), Resource::Snapshot)
                    .await
                    .unwrap(),
                commit.then_some((4, 3))
            );
        }
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    server.close(client).await;
}
