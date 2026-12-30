//! Exercise recipient delivery through the encrypted page reader and retained send APIs.
use super::*;

fn denied() -> Outcome {
    Outcome::Error(syntra_core::proto::RpcError {
        code: syntra_core::ErrorCode::PermissionDenied as i32,
        message: String::new(),
    })
}

#[tokio::test]
async fn action_owner_preserves_independent_album_ids_across_disclosure_changes() {
    use crate::sending::SendError;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let hidden = success(&[(KEY, None), (7, None), (-1, None)]);
    run(db.clone(), async |reader, pass, calls| {
        // The starting cut retires earlier message scopes. Only a send made
        // in the current projection may hydrate the newly disclosed sibling.
        let album = action(&db, "album", &[KEY, 7, -1]);
        let sending = reader.sending();
        let query = || sending.get_send_status(album.job_id.clone(), None);
        let (result, ()) = tokio::join!(Box::pin(query()), async {
            calls
                .status(KEY)
                .await
                .send(answer(hidden.clone()))
                .unwrap();
        });
        let initial = result.unwrap();
        assert_eq!(initial.state, S::ActionSucceeded);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![accepted(7, 21), accepted(-1, 22)]).await;
            let held = calls.status(KEY).await;
            assert!(matches!(Box::pin(query()).await, Err(SendError::Busy)));
            assert_eq!(read(&db, USER, &album), initial);
            held.send(answer(hidden.clone())).unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let committed = read(&db, USER, &album);
        assert_eq!(committed.revision, initial.revision + 1);
        assert_eq!(committed.response, initial.response);
        let evidence = || {
            db.outgoing_action_evidence(USER, &album.source, &album.job_id)
                .unwrap()
                .unwrap()
        };
        let private = evidence();
        assert!(p::SendStatus::decode(&*private).is_err());
        for wrong in [
            success(&[(KEY, None), (7, Some(23)), (-1, None)]),
            success(&[(KEY, Some(22)), (7, None), (-1, None)]),
        ] {
            let (result, ()) = tokio::join!(Box::pin(query()), async {
                calls.status(KEY).await.send(answer(wrong)).unwrap();
            });
            assert!(matches!(result, Err(SendError::Conflict)));
            assert_eq!(read(&db, USER, &album), committed);
            assert_eq!(evidence(), private);
        }
        // Only the newly visible sibling can trigger an ordinary body read.
        let sibling = success(&[(KEY, Some(20)), (7, None), (-1, None)]);
        let (result, ()) = tokio::join!(Box::pin(query()), async {
            calls
                .status(KEY)
                .await
                .send(answer(sibling.clone()))
                .unwrap();
            calls
                .expect(
                    tinkle_sdk_schema::sync::GET_MESSAGES_METHOD,
                    p::GetMessagesRequest {
                        target: Some(target()),
                        message_ids: vec![20],
                    },
                )
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
        });
        let refreshed = result.unwrap();
        assert_eq!(refreshed.revision, committed.revision + 1);
        assert_eq!(
            sending
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(sibling)
        );
        assert_eq!(
            p::SendStatus::decode(&*evidence()).unwrap(),
            success(&[(KEY, Some(20)), (7, Some(21)), (-1, Some(22))])
        );
        let (result, ()) = tokio::join!(Box::pin(query()), async {
            calls
                .status(KEY)
                .await
                .send(answer(hidden.clone()))
                .unwrap();
        });
        result.unwrap();
        assert_eq!(
            sending
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(hidden.clone())
        );
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.advance(b"next", b"bad", vec![accepted(7, 24)]).await;
            calls
                .status(KEY)
                .await
                .send(answer(hidden.clone()))
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        assert_eq!(db.file_refcount(USER, "", 77).unwrap(), 0);
    })
    .await;
}

#[tokio::test]
async fn terminal_album_failure_blocks_member_acceptance_and_stale_noop() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let failure = p::SendStatus {
        accepted: vec![],
        state: 4,
        failure: 1,
        ..success(&[(KEY, None), (7, None)])
    };
    run(db.clone(), async |reader, pass, calls| {
        let album = action(&db, "album", &[KEY, 7]);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![status_hint(KEY, 3)]).await;
            calls
                .status(KEY)
                .await
                .send(answer(failure.clone()))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let failed = read(&db, USER, &album);
        assert_eq!(failed.state, S::ActionFailed);
        assert_eq!(
            reader
                .sending()
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(failure.clone())
        );
        for change in [accepted(7, ID), status_hint(KEY, 3)] {
            let replace = matches!(change, Change::SendStatusChanged(_));
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.advance(b"next", b"bad", vec![change, body(9)]).await;
                let held = calls.status(KEY).await;
                if replace {
                    // A local slot can be reused at the same revision with a different manifest.
                    assert!(db
                        .discard_outgoing(USER, &album.source, &album.job_id)
                        .unwrap());
                    let other = action(&db, "album", &[KEY, 8]);
                    assert!(db
                        .transition_outgoing_action(
                            USER,
                            &other,
                            failed.state,
                            &failed.response,
                            None
                        )
                        .unwrap());
                    assert_eq!(read(&db, USER, &other).revision, failed.revision);
                }
                held.send(answer(failure.clone())).unwrap();
            });
            assert!(step.is_err());
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"next"[..])
            );
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        }
    })
    .await;
}

fn schedule_album(db: &Storage) -> OutgoingJob {
    let request = p::SendAlbumRequest {
        target: Some(target()),
        schedule_date: Some(123),
        items: [-5, 42]
            .into_iter()
            .map(|idempotency_key| p::AlbumItem {
                idempotency_key,
                media: Some(p::MediaSource {
                    media: Some(p::media_source::Media::Photo(p::PhotoSource {
                        file_id: 77,
                        ..Default::default()
                    })),
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    dispatch(
        db,
        USER,
        OutgoingJob {
            method: SEND_ALBUM.into(),
            payload: request.encode_to_vec(),
            ..job(db, "scheduled", -5)
        },
    )
}

fn delivered(id: i64, key: i64, seq: i64) -> p::ScheduledMessage {
    p::ScheduledMessage {
        album_id: Some(88),
        message: Some(p::Message {
            target: Some(target()),
            message_id: id,
            from_id: 42,
            album_id: Some(88),
            schedule_date: Some(123),
            scheduled_state: p::MessageScheduledState::Sent as i32,
            accept_seq: Some(seq),
            message: "not history".into(),
            ..Default::default()
        }),
        ..descriptor(id, key, 3)
    }
}

#[tokio::test]
async fn mixed_original_ids_roll_back_then_allow_distinct_targets_and_partial_delivery() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let schedule = schedule_album(&db);
    let album = action(&db, "album", &[KEY, 7]);
    let text = dispatch(&db, USER, job(&db, "text", -1));
    run(db.clone(), async |reader, pass, calls| {
        // The independently accepted sibling remains withheld by the status owner.
        let status = success(&[(KEY, Some(ID + 1)), (7, None)]);
        for id in [ID, ID + 1, ID + 2] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .page(vec![
                        scheduled(vec![id]),
                        accepted(-1, ID),
                        accepted(7, ID + 2),
                        body(9),
                    ])
                    .await;
                calls
                    .status(KEY)
                    .await
                    .send(answer(status.clone()))
                    .unwrap();
                calls
                    .scheduled(vec![id], vec![])
                    .await
                    .send(jobs(vec![delivered(id, 42, 9)]))
                    .unwrap();
            });
            assert!(step.is_err());
            for job in [&schedule, &album, &text] {
                assert_eq!(&read(&db, USER, job), job);
                assert!(db
                    .outgoing_action_evidence(USER, &job.source, &job.job_id)
                    .unwrap()
                    .is_none());
            }
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
        }
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .page(vec![
                    accepted(-1, ID),
                    accepted(7, ID + 2),
                    Change::MessageAccepted(p::MessageAccepted {
                        target: Some(parse_target_key("target:user:7").unwrap()),
                        idempotency_key: KEY,
                        message_id: ID + 3,
                    }),
                    scheduled(vec![ID + 3]),
                ])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(status.clone()))
                .unwrap();
            calls
                .scheduled(vec![ID + 3], vec![])
                .await
                .send(jobs(vec![delivered(ID + 3, 42, 9)]))
                .unwrap();
        });
        step.unwrap();
        assert_eq!(read(&db, USER, &text).state, S::Accepted);
        let partial = read(&db, USER, &schedule);
        assert_eq!(partial.state, schedule.state);
        assert_eq!(partial.revision, schedule.revision + 1);
        assert_eq!(
            reader
                .sending()
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(status)
        );

        // Neither path needs a fresh hint for the other retained owner.
        for id in [ID, ID + 2] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .advance(b"next", b"bad", vec![scheduled(vec![id])])
                    .await;
                calls
                    .scheduled(vec![id], vec![])
                    .await
                    .send(jobs(vec![delivered(id, -5, 8)]))
                    .unwrap();
            });
            assert!(step.is_err());
            assert_eq!(read(&db, USER, &schedule), partial);
        }
        let (step, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.advance(b"next", b"bad", vec![accepted(99, ID + 3)])
        );
        assert!(step.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"next", b"done", vec![scheduled(vec![30])])
                .await;
            calls
                .scheduled(vec![30], vec![])
                .await
                .send(jobs(vec![delivered(30, -5, 8)]))
                .unwrap();
        });
        step.unwrap();
        assert_eq!(read(&db, USER, &schedule).state, S::Accepted);
    })
    .await;
}

#[tokio::test]
async fn schedule_checks_private_immediate_identity_even_after_withdrawal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let schedule = schedule_album(&db);
    let send = dispatch(&db, USER, job(&db, "hidden", KEY));
    assert!(db
        .transition_outgoing(USER, &send, S::Accepted, &[])
        .unwrap());
    let hidden = read(&db, USER, &send);
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(
            reader.update_step(pass, true),
            calls.page(vec![accepted(KEY, ID)])
        );
        step.unwrap();
        assert_eq!(read(&db, USER, &send), hidden);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"next", b"bad", vec![scheduled(vec![])])
                .await;
            calls
                .scheduled(vec![], vec![-5, 42])
                .await
                .send(jobs(vec![delivered(30, -5, 8), delivered(ID, 42, 9)]))
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(read(&db, USER, &schedule), schedule);
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
    })
    .await;
}

#[tokio::test]
async fn committed_sender_pass_waits_for_status_and_complete_schedule() {
    use crate::CloudSyncStatus;
    use std::sync::atomic::Ordering;
    use tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sender-pass");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let album = action(&db, "album", &[KEY, 7]);
    let schedule = schedule_album(&db);
    run(db.clone(), async |reader, _, calls| {
        let mut reader = reader.background_clone();
        reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
        let manager = reader.live_mgr().await.unwrap();
        let clock = (
            manager.cloud_hints.load(Ordering::SeqCst),
            reader.call_generation.as_ref().unwrap().dialogs.revision(),
        );
        let deployment = reader.recipient_deployment().await.unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        let checkpoint = || {
            sql.query_row(
                "SELECT checkpoint FROM recipient_updates_v1 WHERE principal=? AND deployment=?",
                (USER, &deployment),
                |row| row.get::<_, Vec<u8>>(0),
            )
            .unwrap()
        };
        let check = async {
            let mut progress = manager.cloud_status.subscribe();
            calls
                .expect(
                    GET_DIALOGS,
                    p::GetDialogsRequest {
                        limit: Some(100),
                        ..Default::default()
                    },
                )
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
            calls
                .page(vec![accepted(7, 21), status_hint(KEY, 3), scheduled(vec![])])
                .await;
            let withheld = success(&[(KEY, None), (7, None)]);
            calls
                .status(KEY)
                .await
                .send(answer(withheld.clone()))
                .unwrap();
            let held = calls.scheduled(vec![], vec![-5, 42]).await;
            assert_eq!(checkpoint().as_slice(), b"cut");
            assert_eq!(read(&db, USER, &album), album);
            assert_eq!(read(&db, USER, &schedule), schedule);
            held.send(jobs(vec![delivered(30, -5, 8), delivered(29, 42, 9)]))
                .unwrap();
            let done = progress
                .wait_for(|p| {
                    matches!(
                        p.status,
                        CloudSyncStatus::CaughtUp | CloudSyncStatus::Failed
                    )
                })
                .await
                .unwrap()
                .status;
            assert_eq!(done, CloudSyncStatus::CaughtUp);
            assert_eq!(checkpoint().as_slice(), b"next");
            assert_eq!(
                reader
                    .sending()
                    .retained_send_status(album.job_id.clone())
                    .await
                    .unwrap(),
                Some(withheld)
            );
            let done = read(&db, USER, &schedule);
            assert_eq!(done.state, S::Accepted);
            assert!(done.response.is_empty());
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
            assert_eq!(db.file_refcount(USER, "", 77).unwrap(), 0);
        };
        tokio::select! {
            result = reader.cloud_pass(&manager, USER.into(), clock) => panic!("pass exited: {result:?}"),
            () = check => {},
        }
    })
    .await;
}

#[tokio::test]
async fn schedule_only_overlap_and_unresolved_omission_block_mixed_progress() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let schedule = schedule_album(&db);
    run(db.clone(), async |reader, pass, calls| {
        for overlap in [false, true] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(vec![scheduled(vec![]), body(9)]).await;
                let held = calls.scheduled(vec![], vec![-5, 42]).await;
                let mut rows = vec![delivered(30, -5, 8)];
                if overlap {
                    rows.push(delivered(29, 42, 9));
                    reader.live_mgr().await.unwrap().mark_action_hint();
                }
                held.send(jobs(rows)).unwrap();
            });
            assert!(step.is_err());
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            assert_eq!(read(&db, USER, &schedule), schedule);
            assert!(db
                .outgoing_action_evidence(USER, &schedule.source, &schedule.job_id)
                .unwrap()
                .is_none());
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn explicit_schedule_members_accumulate_without_inferred_sibling_delivery() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let schedule = schedule_album(&db);
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(vec![scheduled(vec![29])]).await;
            calls
                .scheduled(vec![29], vec![])
                .await
                .send(jobs(vec![delivered(29, 42, 9)]))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let partial = read(&db, USER, &schedule);
        assert_eq!(partial.state, schedule.state);
        assert_eq!(partial.revision, schedule.revision + 1);
        for wrong in [
            delivered(30, -5, 10),
            p::ScheduledMessage {
                album_id: Some(88),
                ..descriptor(30, -5, 4)
            },
        ] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .advance(b"next", b"bad", vec![scheduled(vec![30])])
                    .await;
                calls
                    .scheduled(vec![30], vec![])
                    .await
                    .send(jobs(vec![wrong]))
                    .unwrap();
            });
            assert!(step.is_err());
            assert_eq!(read(&db, USER, &schedule), partial);
        }
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"next", b"complete", vec![scheduled(vec![30])])
                .await;
            calls
                .scheduled(vec![30], vec![])
                .await
                .send(jobs(vec![p::ScheduledMessage {
                    album_id: Some(88),
                    ..descriptor(30, -5, 3)
                }]))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let done = read(&db, USER, &schedule);
        assert_eq!(done.state, S::Accepted);
        assert!(done.response.is_empty());
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
}

#[tokio::test]
async fn scheduled_manifest_checks_order_and_late_owner_change_before_mixed_commit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let schedule = schedule_album(&db);
    let text = dispatch(&db, USER, job(&db, "text", KEY));
    run(db.clone(), async |reader, pass, calls| {
        let changes = || vec![accepted(KEY, ID), body(9), scheduled(vec![21, 30])];
        let good = || vec![delivered(21, 42, 9), delivered(30, -5, 8)];
        for case in 0..7 {
            let mut rows = good();
            match case {
                0 => rows[1] = delivered(30, -5, 10),
                1 => rows[1].message.as_mut().unwrap().from_id = 43,
                2 => rows[1].message.as_mut().unwrap().schedule_date = Some(456),
                3 => rows[1].scheduled_at.as_mut().unwrap().nanos = 1,
                4 => rows[1].idempotency_key = 33,
                5 => {
                    rows[1].message = None;
                    rows[1].state = 4;
                }
                _ => (),
            }
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(changes()).await;
                let held = calls.scheduled(vec![21, 30], vec![]).await;
                if case == 6 {
                    assert!(db
                        .transition_outgoing(USER, &schedule, S::Unconfirmed, &[])
                        .unwrap());
                }
                held.send(jobs(rows)).unwrap();
            });
            assert!(step.is_err(), "case {case}");
            assert_eq!(
                reader.position(pass).await.unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            assert_eq!(read(&db, USER, &text), text);
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        }
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .scheduled(vec![21, 30], vec![])
                .await
                .send(jobs(good()))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Rescan)));
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        let delivered = read(&db, USER, &schedule);
        assert_eq!(delivered.state, S::Accepted);
        assert!(delivered.response.is_empty());
        assert_eq!(read(&db, USER, &text).state, S::Accepted);
        assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), vec![ID]);
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
}

async fn reset(reader: &Client, pass: &Pass, calls: &mut Calls) {
    let (step, ()) = tokio::join!(reader.update_step(pass, false), async {
        let reply = calls
            .expect(
                LIST_UPDATES,
                p::ListUpdatesRequest {
                    after_checkpoint: b"next".as_slice().into(),
                    limit: LIMIT,
                },
            )
            .await;
        reply
            .send(Outcome::Payload(
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::ResetRequired(
                        p::UpdateResetRequired {
                            baseline: Some(p::UpdateState {
                                checkpoint: b"reset".as_slice().into(),
                            }),
                        },
                    )),
                }
                .encode_to_vec(),
            ))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Rescan)));
    let pos = reader.position(pass).await.unwrap();
    assert!(pos.pending() == Pending::Build);
    assert!(pos.checkpoint().is_none());
    assert!(matches!(
        reader.update_step(pass, false).await,
        Ok(Step::Scan)
    ));
}

#[tokio::test]
async fn recipient_sender_denial_restart_reset_and_withheld_album_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let text = dispatch(&db, USER, job(&db, "original", -1));
    let album = action(&db, "album", &[KEY, 7]);
    let schedule = schedule_album(&db);
    let changes = || {
        vec![
            accepted(-1, ID),
            accepted(7, 21),
            status_hint(KEY, 3),
            scheduled(vec![]),
        ]
    };
    let withheld = success(&[(KEY, None), (7, None)]);
    // PermissionDenied withdraws this Returning generation. Inspect the original
    // installation directly and require fresh admission for the next page attempt.
    for deny_status in [true, false] {
        run(db.clone(), async |reader, pass, calls| {
            let deployment = reader.recipient_deployment().await.unwrap();
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls.page(changes()).await;
                let reply = calls.status(KEY).await;
                if deny_status {
                    reply.send(denied()).unwrap();
                } else {
                    reply.send(answer(withheld.clone())).unwrap();
                    calls
                        .scheduled(vec![], vec![-5, 42])
                        .await
                        .send(denied())
                        .unwrap();
                }
            });
            assert!(matches!(step, Err(error) if error.code() == syntra_core::ErrorCode::PermissionDenied));
            assert!(reader.check_cloud_generation().is_err());
            assert_eq!(
                pass.position(&db, &deployment).unwrap().checkpoint(),
                Some(&b"cut"[..])
            );
            for job in [&text, &album, &schedule] {
                assert_eq!(&read(&db, USER, job), job);
            }
            assert!(db
                .outgoing_action_evidence(USER, &album.source, &album.job_id)
                .unwrap()
                .is_none());
        })
        .await;
    }
    drop(db);
    let db = open();
    run(db.clone(), async |reader, pass, calls| {
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls.page(changes()).await;
            calls
                .status(KEY)
                .await
                .send(answer(withheld.clone()))
                .unwrap();
            let held = calls.scheduled(vec![], vec![-5, 42]).await;
            assert_eq!(read(&db, USER, &text), text);
            assert_eq!(read(&db, USER, &album), album);
            held.send(jobs(vec![
                p::ScheduledMessage {
                    album_id: Some(88),
                    ..descriptor(30, -5, 2)
                },
                p::ScheduledMessage {
                    album_id: Some(88),
                    ..descriptor(29, 42, 2)
                },
            ]))
            .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        let receipt = reader.sending().get(text.job_id.clone()).await.unwrap();
        assert_eq!(receipt.state, S::Accepted);
        assert_eq!(
            p::SendMessageResponse::decode(&*receipt.response).unwrap(),
            p::SendMessageResponse {
                updates: vec![p::Update {
                    change: Some(accepted(-1, ID))
                }],
                ..Default::default()
            }
        );
        assert_eq!(
            reader
                .sending()
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(withheld.clone())
        );
        let observed = read(&db, USER, &schedule);
        assert_eq!(observed.state, schedule.state);
        assert_eq!(observed.revision, schedule.revision + 1);
        assert!(observed.response.is_empty());
        let evidence = db
            .outgoing_action_evidence(USER, &album.source, &album.job_id)
            .unwrap()
            .unwrap();
        let (stored, ids) = crate::sending::actions::send_evidence::read(&evidence).unwrap();
        assert_eq!(stored, withheld);
        assert_eq!(ids.into_iter().collect::<Vec<_>>(), [(7, 21)]);
        assert_eq!(db.file_refcount(USER, "", 77).unwrap(), 0);
    })
    .await;
    drop(db);
    let db = open();
    run(db.clone(), async |reader, pass, calls| {
        let before = read(&db, USER, &album);
        let settled = read(&db, USER, &text);
        let processing = read(&db, USER, &schedule);
        reset(reader, pass, calls).await;
        for change in [accepted(7, 23), accepted(KEY, 21)] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .advance(b"reset", b"wrong", vec![change, body(9)])
                    .await;
                calls
                    .status(KEY)
                    .await
                    .send(answer(withheld.clone()))
                    .unwrap();
            });
            assert!(step.is_err());
            assert_eq!(read(&db, USER, &album), before);
        }
        for rows in [
            vec![],
            vec![delivered(31, -5, 8), delivered(29, 42, 9)],
            vec![
                p::ScheduledMessage {
                    album_id: Some(88),
                    ..descriptor(30, -5, 1)
                },
                delivered(29, 42, 9),
            ],
        ] {
            let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
                calls
                    .advance(b"reset", b"wrong", vec![scheduled(vec![]), body(9)])
                    .await;
                calls
                    .scheduled(vec![], vec![-5, 42])
                    .await
                    .send(jobs(rows))
                    .unwrap();
            });
            assert!(step.is_err());
            assert_eq!(read(&db, USER, &schedule), processing);
        }
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(b"reset", b"wrong", vec![status_hint(KEY, 3), body(9)])
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(success(&[(KEY, None), (7, Some(23))])))
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"reset"[..])
        );
        assert_eq!(read(&db, USER, &album), before);
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        let disclosed = success(&[(KEY, None), (7, Some(21))]);
        let (step, ()) = tokio::join!(reader.update_step(pass, true), async {
            calls
                .advance(
                    b"reset",
                    b"final",
                    vec![
                        accepted(-1, ID),
                        status_hint(KEY, 3),
                        scheduled(vec![]),
                        body(9),
                    ],
                )
                .await;
            calls
                .status(KEY)
                .await
                .send(answer(disclosed.clone()))
                .unwrap();
            calls
                .scheduled(vec![], vec![-5, 42])
                .await
                .send(jobs(vec![delivered(30, -5, 8), delivered(29, 42, 9)]))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Rescan)));
        assert_eq!(
            reader.position(pass).await.unwrap().checkpoint(),
            Some(&b"final"[..])
        );
        assert_eq!(
            reader
                .sending()
                .retained_send_status(album.job_id.clone())
                .await
                .unwrap(),
            Some(disclosed)
        );
        assert_eq!(
            reader.sending().get(text.job_id.clone()).await.unwrap(),
            settled
        );
        let delivered = reader.sending().get(schedule.job_id.clone()).await.unwrap();
        assert_eq!(delivered.state, S::Accepted);
        assert_eq!(delivered.revision, processing.revision + 1);
        assert!(delivered.response.is_empty());
        assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), vec![ID]);
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), None);
    })
    .await;
}
