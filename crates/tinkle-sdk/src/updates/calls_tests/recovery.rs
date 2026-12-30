use super::*;

async fn observed(reader: &Client, populated: bool) {
    for (scope, resource, expected) in [
        (Scope::Direct(7), Resource::Snapshot, (4, 3)),
        (Scope::Group(7), Resource::Snapshot, (5, 2)),
        (Scope::Group(7), Resource::Roster, (21, 1)),
        (Scope::Group(7), Resource::Reminder, (10, 0)),
        (Scope::Group(7), Resource::Invitation(8), (2, 3)),
        (Scope::Group(7), Resource::Presentations, (u64::MAX, 1)),
        (Scope::History, Resource::Snapshot, (0, 1)),
        (Scope::Inbox, Resource::Snapshot, (30, 0)),
    ] {
        assert_eq!(
            calls::local(reader, scope, resource).await.unwrap(),
            populated.then_some(expected)
        );
    }
}

fn state(checkpoint: &'static [u8]) -> p::UpdateState {
    p::UpdateState {
        checkpoint: checkpoint.into(),
    }
}

#[tokio::test]
async fn scheduled_reminder_rejects_same_revision_toggle_and_impossible_live_cancellation() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let reminder = update(Change::GroupCallStartReminderChanged(
        p::GroupCallStartReminderChanged {
            group_call_id: 7,
            revision: 9,
        },
    ));
    let scheduled = p::GroupCall {
        revision: 4,
        participants_revision: 20,
        participant_count: 0,
        state: Some(p::group_call::State::ScheduledFor(
            at(4_102_444_800).unwrap(),
        )),
        ..group()
    };
    for (after, next, enabled) in [
        (b"cut".as_slice(), b"scheduled".as_slice(), true),
        (b"scheduled", b"conflict", false),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(after, next, vec![reminder.clone(), reminder.clone()])
                .await;
            reply(
                &mut server,
                rpc::GET_GROUP_CALL,
                lookup(),
                p::GetGroupCallResponse {
                    group_call: Some(scheduled.clone()),
                    start_reminder_enabled: enabled,
                    start_reminder_revision: 9,
                    ..Default::default()
                },
            )
            .await;
        });
        assert_eq!(step.is_ok(), enabled);
        assert_eq!(
            calls::local(&reader, Scope::Group(7), Resource::Reminder)
                .await
                .unwrap(),
            enabled.then_some((9, 1))
        );
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"scheduled", b"cancelled", vec![group_hint()])
            .await;
        let cancelled = p::GroupCall {
            revision: 6,
            participants_revision: 22,
            state: Some(p::group_call::State::CancelledAt(at(110).unwrap())),
            ..scheduled
        };
        reply(
            &mut server,
            rpc::GET_GROUP_CALL,
            lookup(),
            p::GetGroupCallResponse {
                group_call: Some(cancelled),
                ..current()
            },
        )
        .await;
    });
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"scheduled".as_slice())
    );
    server.close(client).await;
}

async fn direct_read(server: &mut Gateway) {
    reply(
        server,
        rpc::GET_CALL,
        p::GetCallRequest {
            selector: Some(p::get_call_request::Selector::CallId(7)),
        },
        p::GetCallResponse {
            call: Some(direct()),
        },
    )
    .await;
}

// Reserve 1 direct + 12 group reads before the final 20 inbox/history reads.
async fn private_turn(server: &mut Gateway) {
    direct_read(server).await;
    reply(server, rpc::GET_GROUP_CALL, lookup(), current()).await;
    roster_and_shares(server).await;
}

async fn live_access(client: &Client) {
    let manager = client.live_mgr().await.unwrap();
    let socket = client.session_generation().unwrap();
    manager.calls.as_ref().unwrap().apply(
        &[access()],
        client.reconcile_epoch(),
        socket.source_revision,
    );
    assert!(socket.call_visibility.access.pending());
}

#[tokio::test]
async fn live_access_fences_held_group_before_sql_and_allows_fresh_read() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"late", vec![group_hint()]).await;
        let held = server.request(rpc::GET_GROUP_CALL, lookup()).await;
        // The pump has observed the negative but not acquired the writer yet.
        live_access(&client).await;
        held.send(Outcome::Payload(current().encode_to_vec()))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    assert_eq!(
        calls::local(&reader, Scope::Group(7), Resource::Snapshot)
            .await
            .unwrap(),
        None
    );
    reader.flush_call_access().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"fresh", vec![group_hint()]).await;
        reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
    });
    step.unwrap();
    assert_eq!(
        calls::local(&reader, Scope::Group(7), Resource::Snapshot)
            .await
            .unwrap(),
        Some((5, 2))
    );
    live_access(&client).await;
    reader.flush_call_access().await.unwrap();
    assert_eq!(
        calls::local(&reader, Scope::Group(7), Resource::Snapshot)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"fresh".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn live_access_backlog_survives_a_failed_write_and_drains_before_a_quiet_poll() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pending");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
    step.unwrap();
    observed(&reader, true).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER hold_groups BEFORE UPDATE ON recipient_calls_v1
        WHEN OLD.family=2 BEGIN SELECT RAISE(ABORT,'group write unavailable'); END;",
    )
    .unwrap();
    let socket = reader.session_generation().unwrap();
    let access = &socket.call_visibility.access;
    for id in 100..=228 {
        access.revoke(id);
    }
    // No individual invalidation named group 7. Overflow has to remove
    // it too, without touching the identically numbered direct call.
    assert!(reader.update_step(&pass, false).await.is_err());
    assert!(access.pending());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    sql.execute_batch("DROP TRIGGER hold_groups").unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        let poll = server
            .request(
                LIST_UPDATES,
                p::ListUpdatesRequest {
                    after_checkpoint: b"next".as_slice().into(),
                    limit: 32,
                },
            )
            .await;
        assert!(!access.pending());
        for (scope, expected) in [
            (Scope::Group(7), None),
            (Scope::Inbox, None),
            (Scope::Direct(7), Some((4, 3))),
            (Scope::History, Some((0, 1))),
        ] {
            assert_eq!(
                calls::local(&reader, scope, Resource::Snapshot)
                    .await
                    .unwrap(),
                expected
            );
        }
        poll.send(Outcome::Payload(
            p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::CaughtUp(state(b"next"))),
            }
            .encode_to_vec(),
        ))
        .unwrap();
    });
    step.unwrap();
    server.close(client).await;
}

#[tokio::test]
async fn live_access_discards_only_group_chunk_and_fences_staged_release() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
    step.unwrap();
    server.reset(&reader, &pass).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), private_turn(&mut server));
    assert!(matches!(step, Ok(Step::More)));
    let pos = reader.position(&pass).await.unwrap();
    let (release, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
        invitations(&mut server).await;
        history(&mut server).await;
    });
    let release = release.unwrap();
    live_access(&client).await;
    assert!(release.commit(&db, Transition::Scanned, || true).is_err());
    reader.flush_call_access().await.unwrap();
    observed(&reader, false).await;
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
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.checkpoint().is_none());
    // Only the untouched direct chunk can still count toward the release.
    let (fresh, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
        reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
        roster_and_shares(&mut server).await;
        invitations(&mut server).await;
        history(&mut server).await;
    });
    fresh
        .unwrap()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    observed(&reader, true).await;
    server.close(client).await;
}

#[tokio::test]
async fn failed_live_access_write_cannot_cross_socket_and_database_reopen() {
    for building in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("failed-access");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
        step.unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        if building {
            server.reset(&reader, &pass).await;
            let (step, ()) =
                tokio::join!(reader.update_step(&pass, true), private_turn(&mut server));
            assert!(matches!(step, Ok(Step::More)));
            sql.execute_batch(
                "CREATE TRIGGER hold_access BEFORE DELETE ON recipient_call_chunks_v1
                 WHEN OLD.family=2 BEGIN SELECT RAISE(ABORT,'chunk busy'); END;",
            )
            .unwrap();
        } else {
            sql.execute_batch(
                "CREATE TRIGGER hold_access BEFORE UPDATE ON recipient_calls_v1
                 WHEN OLD.family=2 BEGIN SELECT RAISE(ABORT,'group busy'); END;",
            )
            .unwrap();
        }
        live_access(&client).await;
        assert!(reader.flush_call_access().await.is_err());
        server.close(client).await;
        drop((reader, db, sql));

        let db = open();
        let (client, mut server) = connected(db.clone()).await;
        let reader = client.own_dialog_scope(42).await.unwrap();
        let pass = Pass {
            id: pass.id + 1,
            ..pass
        };
        pass.begin(&db).unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        for scope in [Scope::Group(7), Scope::Inbox] {
            assert_eq!(
                calls::local(&reader, scope, Resource::Snapshot)
                    .await
                    .unwrap(),
                None
            );
        }
        // The new reader must fail closed even with no in-memory notification.
        assert!(reader.flush_call_access().await.is_err());
        sql.execute_batch("DROP TRIGGER hold_access").unwrap();
        if building {
            let pos = reader.position(&pass).await.unwrap();
            assert!(pos.checkpoint().is_none());
            let (fresh, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
                // The direct chunk survives. Only a fresh group read can release this build.
                reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
                roster_and_shares(&mut server).await;
                invitations(&mut server).await;
                history(&mut server).await;
            });
            observed(&reader, false).await;
            fresh
                .unwrap()
                .commit(&db, Transition::Scanned, || true)
                .unwrap();
            observed(&reader, true).await;
        } else {
            reader.flush_call_access().await.unwrap();
            assert_eq!(evidence(&sql), [(1, 1, 4, 3), (3, 1, 0, 1)]);
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"next".as_slice())
            );
        }
        server.close(client).await;
    }
}

#[tokio::test]
async fn foreground_reset_rebuilds_prior_collections_after_reopen_without_another_hint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls");
    for cut in [b"cut".as_slice(), b"reset"] {
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, mut server) = connected(db).await;
        let mut reader = client.own_dialog_scope(42).await.unwrap();
        reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
        let mgr = reader.live_mgr().await.unwrap();
        let mut status = mgr.cloud_status.subscribe();
        let changes = client.subscribe_chat_revisions(42).await.unwrap();
        observed(&reader, false).await;
        let pass = || Box::pin(reader.cloud_pass(&mgr, "user:42".into(), (0, 0)));
        timeout(PAGE_TIME, async {
            tokio::select! {
                ended = pass() => panic!("premature end of foreground pass: {ended:?}"),
                () = async {
                    if cut == b"cut" {
                        reply(&mut server, GET_UPDATE_STATE, p::GetUpdateStateRequest {},
                            p::GetUpdateStateResponse { state: Some(state(cut)) }).await;
                    }
                    server.dialogs(None).await.send(Outcome::Payload(vec![])).unwrap();
                    if cut == b"reset" {
                        private_turn(&mut server).await;
                    }
                    benefits_tests::empty_inventory(&mut server).await;
                    if cut == b"reset" {
                        // Inventory starts only after the hidden turn has committed.
                        observed(&reader, false).await;
                        assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
                        let before = changes.next().await.unwrap().unwrap();
                        invitations(&mut server).await;
                        history(&mut server).await;
                        assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
                        let poll = server.request(LIST_UPDATES, p::ListUpdatesRequest {
                            after_checkpoint: cut.into(), limit: LIMIT,
                        }).await;
                        observed(&reader, true).await;
                        assert!(changes.next().await.unwrap().unwrap().revision > before.revision);
                        poll.send(Outcome::Payload(p::ListUpdatesResponse {
                            result: Some(p::list_updates_response::Result::CaughtUp(state(cut))),
                        }.encode_to_vec())).unwrap();
                        let done = status.wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed)).await.unwrap();
                        assert_eq!(done.status, Status::CaughtUp);
                        return;
                    }
                    // The cut has no call inventory. Wait for the actual poll before
                    // taking the baseline so discovery cannot supply the wake.
                    let poll = server.request(LIST_UPDATES, p::ListUpdatesRequest {
                        after_checkpoint: cut.into(), limit: LIMIT,
                    }).await;
                    let before = changes.next().await.unwrap().unwrap();
                    observed(&reader, false).await;
                    let mut updates = mixed();
                    updates.pop(); // unrelated message history
                    let batch = p::UpdateBatch { updates, next_state: Some(state(b"next")) };
                    poll.send(Outcome::Payload(p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::Complete(batch)),
                    }.encode_to_vec())).unwrap();
                    call_reads(&mut server).await;
                    let done = status.wait_for(|v| matches!(v.status, Status::CaughtUp | Status::Failed)).await.unwrap();
                    assert_eq!(done.status, Status::CaughtUp);
                    drop(done);
                    assert!(changes.next().await.unwrap().unwrap().revision > before.revision);
                    observed(&reader, true).await;
                } => {}
            }
        }).await.unwrap();
        if cut == b"cut" {
            let (reset, ()) = timeout(PAGE_TIME, async {
                tokio::join!(
                    pass(),
                    reply(
                        &mut server,
                        LIST_UPDATES,
                        p::ListUpdatesRequest {
                            after_checkpoint: b"next".as_slice().into(),
                            limit: LIMIT
                        },
                        p::ListUpdatesResponse {
                            result: Some(p::list_updates_response::Result::ResetRequired(
                                p::UpdateResetRequired {
                                    baseline: Some(state(b"reset"))
                                }
                            )),
                        }
                    )
                )
            })
            .await
            .unwrap();
            reset.unwrap();
            assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp);
            observed(&reader, false).await;
        }
        server.close(client).await;
    }
}

#[tokio::test]
async fn reset_omission_and_rollback_keep_exact_selectors_until_scan_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rollback");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
    step.unwrap();
    server.reset(&reader, &pass).await;
    let pending = reader.position(&pass).await.unwrap();
    assert!(pending.commit(&db, Transition::Scanned, || true).is_err());
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), private_turn(&mut server));
    assert!(matches!(step, Ok(Step::More)));
    observed(&reader, false).await;
    let mut pending = reader.position(&pass).await.unwrap();
    assert!(pending.checkpoint().is_none());
    assert!(
        pending
            .call_rebuild_scopes(&db, &pass, &deployment)
            .unwrap()
            == [Scope::History, Scope::Inbox]
    );
    assert!(pending.commit(&db, Transition::Scanned, || true).is_err());

    // Inject a past deadline into scratch only, without sleeping or changing
    // the authoritative clock. A denied reread must not restore the old fact.
    let sql = rusqlite::Connection::open(&path).unwrap();
    let expire_direct = |sql: &rusqlite::Connection, pass: &Pass| {
        assert_eq!(
            sql.execute(
                "UPDATE recipient_call_chunks_v1 SET expires=1 WHERE principal=? AND deployment=?
                 AND family=1 AND parent=7 AND kind=1",
                (&pass.principal, &deployment),
            )
            .unwrap(),
            1
        );
    };
    expire_direct(&sql, &pass);
    let pos = reader.position(&pass).await.unwrap();
    let (denied, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
        deny(
            server
                .request(
                    rpc::GET_CALL,
                    p::GetCallRequest {
                        selector: Some(p::get_call_request::Selector::CallId(7)),
                    },
                )
                .await,
        );
    });
    assert!(denied.is_err());
    assert!(client.session_state.denied());
    assert!(evidence(&sql).is_empty());
    assert!(pass
        .position(&db, &deployment)
        .unwrap()
        .checkpoint()
        .is_none());
    server.close(client).await;
    drop((reader, sql, db));

    let db = open();
    let (client, mut server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    assert_eq!(reader.recipient_deployment().await.unwrap(), deployment);
    let pass = Pass {
        id: pass.id + 1,
        ..pass
    };
    pass.begin(&db).unwrap();
    observed(&reader, false).await;
    // Reopen cannot carry group authority across sockets. Reauthorize the
    // private turn once, then exercise expiration and rollback on this socket.
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), private_turn(&mut server));
    assert!(matches!(step, Ok(Step::More)));
    expire_direct(&rusqlite::Connection::open(&path).unwrap(), &pass);
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let before = changes.next().await.unwrap().unwrap().revision;
    for commit in [false, true] {
        // The expired direct selector must be reauthorized on every retry.
        // The reauthorized group chunk survives same-socket rollback.
        let mut probe = reader.position(&pass).await.unwrap();
        assert!(
            probe.call_rebuild_scopes(&db, &pass, &deployment).unwrap()
                == [Scope::Direct(7), Scope::History, Scope::Inbox]
        );
        let pos = reader.position(&pass).await.unwrap();
        let (rebuilt, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
            direct_read(&mut server).await;
            // A different ID at the same count is not a replacement selector.
            reply(
                &mut server,
                rpc::LIST_GROUP_CALL_INVITATIONS,
                p::ListGroupCallInvitationsRequest {
                    page_size: 100,
                    page_token: String::new(),
                },
                p::ListGroupCallInvitationsResponse {
                    revision: 31,
                    invitations: vec![p::GroupCallInvitation {
                        invitation_id: 9,
                        ..invite()
                    }],
                    ..Default::default()
                },
            )
            .await;
            history(&mut server).await;
        });
        observed(&reader, false).await;
        assert_eq!(
            rebuilt
                .unwrap()
                .commit(&db, Transition::Scanned, || commit)
                .is_ok(),
            commit
        );
        if !commit {
            observed(&reader, false).await;
            assert!(reader.position(&pass).await.unwrap().checkpoint().is_none());
        }
    }
    assert!(changes.next().await.unwrap().unwrap().revision > before);
    for (scope, resource, expected) in [
        (Scope::Direct(7), Resource::Snapshot, (4, 3)),
        (Scope::Group(7), Resource::Snapshot, (5, 2)),
        (Scope::Group(7), Resource::Roster, (21, 1)),
        (Scope::Group(7), Resource::Reminder, (10, 0)),
        (Scope::Group(7), Resource::Presentations, (u64::MAX, 1)),
        (Scope::History, Resource::Snapshot, (0, 1)),
    ] {
        assert_eq!(
            calls::local(&reader, scope, resource).await.unwrap(),
            Some(expected)
        );
    }
    for id in [8, 9] {
        assert_eq!(
            calls::local(&reader, Scope::Group(7), Resource::Invitation(id))
                .await
                .unwrap(),
            None
        );
    }
    assert_eq!(
        calls::local(&reader, Scope::Inbox, Resource::Snapshot)
            .await
            .unwrap(),
        Some((31, 0))
    );
    server.close(client).await;
}

#[tokio::test]
async fn reset_rechecks_direct_presentations_and_wakes_on_same_count_replacement() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let call = reference(Kind::CallId(7));
    let read = async |server: &mut Gateway, revision, presenter_user_id| {
        reply(
            server,
            rpc::GET_CALL,
            p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(7)),
            },
            p::GetCallResponse {
                call: Some(direct()),
            },
        )
        .await;
        reply(
            server,
            rpc::LIST_CALL_PRESENTATIONS,
            p::ListCallPresentationsRequest { call },
            p::ListCallPresentationsResponse {
                revision,
                presentations: vec![p::CallPresentation {
                    call,
                    presentation_id: format!("01234567-8901-7abc-8def-01234567890{revision}"),
                    presenter_user_id,
                    participant_id: None,
                    started_at: at(106),
                }],
            },
        )
        .await;
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let hint = update(Change::CallPresentationChanged(
            p::CallPresentationChanged { call, revision: 3 },
        ));
        server.page(b"cut", b"next", vec![hint]).await;
        read(&mut server, 3, 3).await;
    });
    step.unwrap();
    server.reset(&reader, &pass).await;
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let before = changes.next().await.unwrap().unwrap().revision;
    let pos = reader.position(&pass).await.unwrap();
    let (rebuilt, ()) = tokio::join!(
        calls::rebuild(&reader, &pass, pos),
        read(&mut server, 4, 42)
    );
    rebuilt
        .unwrap()
        .commit(&db, Transition::Scanned, || true)
        .unwrap();
    assert!(changes.next().await.unwrap().unwrap().revision > before);
    assert_eq!(
        calls::local(&reader, Scope::Direct(7), Resource::Presentations)
            .await
            .unwrap(),
        Some((4, 1))
    );
    server.close(client).await;
}

#[tokio::test]
async fn reset_skips_revoked_group_and_denial_cannot_release_remaining_history() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"group", vec![group_hint(), changed()])
            .await;
        reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
        history(&mut server).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"group", b"next", vec![access()])
    );
    step.unwrap();
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(calls::rebuild(&reader, &pass, pos), async {
        deny(
            server
                .request(rpc::LIST_CALL_HISTORY, history_request())
                .await,
        );
    });
    assert!(result.is_err());
    assert!(client.session_state.denied());
    assert!(pass
        .position(&db, &deployment)
        .unwrap()
        .checkpoint()
        .is_none());
    server.close(client).await;
}

#[tokio::test]
async fn direct_share_conflict_withholds_until_matching_reread_then_access_only_retires_group() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let mut last = changes.next().await.unwrap().unwrap().revision;
    let call = reference(Kind::CallId(7));
    let share = update(Change::CallPresentationChanged(
        p::CallPresentationChanged { call, revision: 3 },
    ));
    let active = update(Change::CallChanged(p::CallChanged {
        call: Some(direct()),
    }));
    let read = async || {
        calls::local(&reader, Scope::Direct(7), Resource::Presentations)
            .await
            .unwrap()
    };
    for (after, next, conflict) in [
        (b"cut".as_slice(), b"one".as_slice(), false),
        (b"one", b"blocked", true),
        (b"one", b"next", false),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            let entries = if after == b"cut" {
                vec![share.clone(), group_hint()]
            } else {
                vec![active.clone()]
            };
            server.page(after, next, entries).await;
            let held = server
                .request(
                    rpc::GET_CALL,
                    p::GetCallRequest {
                        selector: Some(p::get_call_request::Selector::CallId(7)),
                    },
                )
                .await;
            assert_eq!(read().await, None);
            if conflict {
                let hidden = timeout(PAGE_TIME, changes.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(hidden.revision > last);
                last = hidden.revision;
            }
            held.send(Outcome::Payload(
                p::GetCallResponse {
                    call: Some(direct()),
                }
                .encode_to_vec(),
            ))
            .unwrap();
            let row = p::CallPresentation {
                call,
                presentation_id: "01234567-8901-7abc-8def-012345678901".into(),
                presenter_user_id: if conflict { 42 } else { 3 },
                participant_id: None,
                started_at: at(106),
            };
            reply(
                &mut server,
                rpc::LIST_CALL_PRESENTATIONS,
                p::ListCallPresentationsRequest { call },
                p::ListCallPresentationsResponse {
                    revision: 3,
                    presentations: vec![row],
                },
            )
            .await;
            if after == b"cut" {
                reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
            }
        });
        if conflict {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            assert_eq!(read().await, None);
        } else {
            step.unwrap();
            let committed = timeout(PAGE_TIME, changes.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(committed.revision > last);
            last = committed.revision;
            assert_eq!(read().await, Some((3, 1)));
        }
    }
    let group = async || {
        calls::local(&reader, Scope::Group(7), Resource::Snapshot)
            .await
            .unwrap()
    };
    assert_eq!(group().await, Some((5, 2)));
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"next", b"withdrawn", vec![access(), access()])
    );
    step.unwrap();
    assert!(
        timeout(PAGE_TIME, changes.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision
            > last
    );
    assert_eq!(group().await, None);
    assert_eq!(read().await, Some((3, 1)));
    server.close(client).await;
}

#[tokio::test]
async fn denied_call_reads_retire_only_affected_disclosures_and_keep_the_original_checkpoint() {
    for denied in [
        rpc::GET_CALL,
        rpc::LIST_GROUP_CALL_PARTICIPANTS,
        rpc::LIST_CALL_PRESENTATIONS,
        rpc::LIST_GROUP_CALL_INVITATIONS,
        rpc::LIST_CALL_HISTORY,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("denied");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let db = open();
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let deployment = reader.recipient_deployment().await.unwrap();
        let (result, ()) = tokio::join!(reader.update_step(&pass, true), mixed_reads(&mut server));
        result.unwrap();
        observed(&reader, true).await;
        let (result, ()) = tokio::join!(reader.update_step(&pass, false), async {
            let hint = match denied {
                rpc::GET_CALL => update(Change::CallChanged(p::CallChanged {
                    call: Some(direct()),
                })),
                rpc::LIST_CALL_HISTORY => changed(),
                _ => group_hint(),
            };
            server.page(b"next", b"denied", vec![hint]).await;
            let held = match denied {
                rpc::GET_CALL => {
                    server
                        .request(
                            denied,
                            p::GetCallRequest {
                                selector: Some(p::get_call_request::Selector::CallId(7)),
                            },
                        )
                        .await
                }
                rpc::LIST_CALL_HISTORY => server.request(denied, history_request()).await,
                _ => {
                    reply(&mut server, rpc::GET_GROUP_CALL, lookup(), current()).await;
                    match denied {
                        rpc::LIST_GROUP_CALL_PARTICIPANTS => {
                            server
                                .request(
                                    denied,
                                    p::ListGroupCallParticipantsRequest {
                                        group_call_id: 7,
                                        page_size: 100,
                                        page_token: String::new(),
                                    },
                                )
                                .await
                        }
                        rpc::LIST_CALL_PRESENTATIONS => {
                            roster(&mut server).await;
                            server
                                .request(
                                    denied,
                                    p::ListCallPresentationsRequest {
                                        call: reference(Kind::GroupCallId(7)),
                                    },
                                )
                                .await
                        }
                        _ => {
                            roster_and_shares(&mut server).await;
                            server
                                .request(
                                    denied,
                                    p::ListGroupCallInvitationsRequest {
                                        page_size: 100,
                                        page_token: String::new(),
                                    },
                                )
                                .await
                        }
                    }
                }
            };
            deny(held);
        });
        assert!(result.is_err());
        assert!(client.session_state.denied());
        assert!(calls::local(&reader, Scope::Direct(7), Resource::Snapshot)
            .await
            .is_err());
        server.close(client).await;
        drop((reader, db));
        let db = open();
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        let visible = |scope, resource| {
            db.recipient_call_observation(
                &pass.principal,
                pass.incarnation,
                &deployment,
                scope,
                resource,
            )
            .unwrap()
            .is_some()
        };
        assert_eq!(
            visible(Scope::Direct(7), Resource::Snapshot),
            denied != rpc::GET_CALL
        );
        assert_eq!(
            visible(Scope::History, Resource::Snapshot),
            denied != rpc::LIST_CALL_HISTORY
        );
        for resource in [
            Resource::Snapshot,
            Resource::Roster,
            Resource::Reminder,
            Resource::Invitation(8),
            Resource::Presentations,
        ] {
            assert_eq!(
                visible(Scope::Group(7), resource),
                matches!(denied, rpc::GET_CALL | rpc::LIST_CALL_HISTORY)
            );
        }
    }
}
