//! Recipient tag 43: drive the reader over a held, exact Returning RPC.
use super::*;
use crate::CloudSyncStatus;

const JOB: &str = "local-profile-job";
const MAIN: i64 = 71;
const PHOTO: i64 = i64::MAX;

fn original() -> p::SetProfilePhotoRequest {
    p::SetProfilePhotoRequest {
        request_id: UUID.into(),
        expected_revision: 7,
        source: Some(p::ProfilePhotoSource {
            file_id: MAIN,
            metadata: Some(p::ImageMetadata {
                width: 2,
                height: 2,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 1,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

fn hint(uuid: &str, revision: u64) -> p::Update {
    update(Change::ProfilePhotoUpdateChanged(
        p::ProfilePhotoUpdateChanged {
            request_id: uuid.into(),
            revision,
        },
    ))
}

fn succeeded(id: Option<i64>) -> p::ProfilePhotoUpdate {
    p::ProfilePhotoUpdate {
        request_id: UUID.into(),
        revision: 3,
        state: 3,
        gallery_revision: 8,
        photo_id: id,
        reference_withheld: Some(id.is_none()),
        retain_until: deadline(),
        ..Default::default()
    }
}

fn answer(status: p::ProfilePhotoUpdate, body: bool) -> Outcome {
    Outcome::Payload(
        p::GetProfilePhotoUpdateResponse {
            photo_update: Some(status),
            photo: body.then(original_photo),
        }
        .encode_to_vec(),
    )
}

fn original_photo() -> p::ProfilePhoto {
    p::ProfilePhoto {
        photo_id: PHOTO,
        user_id: 42,
        file_id: MAIN,
        metadata: original().source.unwrap().metadata,
        created_at: deadline(),
        representation_revision: Some(1),
        thumbnail: Some(p::Thumbnail {
            file_id: MAIN + 2,
            width: 1,
            height: 1,
        }),
        ..Default::default()
    }
}

async fn status(server: &mut Gateway) -> tokio::sync::oneshot::Sender<Outcome> {
    server
        .request(
            a::GET_PROFILE_PHOTO_UPDATE,
            p::GetProfilePhotoUpdateRequest {
                request_id: UUID.into(),
            },
        )
        .await
}

fn sibling() -> p::Update {
    update(Change::MessageAdded(p::MessageAdded {
        message: Some(p::Message {
            target: Some(parse_target_key(ROOM).unwrap()),
            from_id: 42,
            message_id: 61,
            accept_seq: Some(1),
            body_revision: Some(1),
            message: "mixed with tag 43".into(),
            ..Default::default()
        }),
    }))
}

fn mixed() -> Vec<p::Update> {
    vec![hint(UUID, 3), sibling(), hint(UUID, 1)]
}

async fn retained(client: &Client) -> Option<p::ProfilePhotoUpdate> {
    client
        .sending()
        .retained_profile_photo_update(JOB.into())
        .await
        .unwrap()
}

fn assert_bodyless(db: &Storage) {
    let job = read(db, JOB);
    assert_eq!(job.payload, original().encode_to_vec());
    let receipt = p::SetProfilePhotoResponse::decode(job.response.as_slice()).unwrap();
    assert_eq!(receipt.gallery_revision, 8);
    assert!(receipt.photo.is_none() && receipt.updates.is_empty());
    assert_eq!(db.file_refcount(USER, "", MAIN).unwrap(), 0);
    assert_eq!(db.file_refcount(USER, "", MAIN + 2).unwrap(), 0);
}

#[tokio::test]
async fn recipient_tag_43_foreground_worker_waits_for_exact_status_and_delivers_receipt_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile-worker");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, mut reader, _, mut server) = start(db.clone()).await;
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
    let before = read(&db, JOB);
    let manager = reader.live_mgr().await.unwrap();
    let generation = reader.call_generation.as_ref().unwrap();
    let clock = (
        manager.cloud_hints.load(Ordering::SeqCst),
        generation.dialogs.revision(),
    );
    // Run the actual pass inline so the separate outbox sweeper cannot settle the job.
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
    let deployment = reader.recipient_deployment().await.unwrap();
    let sql = rusqlite::Connection::open(path).unwrap();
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
        server
            .dialogs(None)
            .await
            .send(Outcome::Payload(vec![]))
            .unwrap();
        server
            .page(b"cut", b"next", vec![hint(UUID, 3), hint(UUID, 1)])
            .await;
        let held = tokio::select! {
            biased;
            _ = progress.wait_for(|s| s.status == CloudSyncStatus::Failed) => {
                panic!("foreground scan failed before requesting profile status")
            }
            held = status(&mut server) => held,
        };
        assert_eq!(read(&db, JOB), before);
        assert_eq!(retained(&client).await, None);
        assert_eq!(checkpoint().as_slice(), b"cut");
        assert_eq!(progress.borrow().status, CloudSyncStatus::Scanning);
        held.send(answer(succeeded(Some(PHOTO)), true)).unwrap();
        let done = progress
            .wait_for(|s| {
                matches!(
                    s.status,
                    CloudSyncStatus::CaughtUp | CloudSyncStatus::Failed
                )
            })
            .await
            .unwrap()
            .status;
        assert_eq!(done, CloudSyncStatus::CaughtUp);
        let job = read(&db, JOB);
        assert_eq!(job.state, S::ActionSucceeded);
        assert_eq!(job.revision, before.revision + 1);
        assert_eq!(retained(&client).await, Some(succeeded(Some(PHOTO))));
        assert_eq!(checkpoint().as_slice(), b"next");
        assert_bodyless(&db);
        while let Some(event) = manager.try_next_event().await {
            assert!(!matches!(
                event,
                crate::SyncEvent::ProfilePhotoUpdateChanged(_)
            ));
        }
    };
    timeout(PAGE_TIME, async {
        tokio::select! {
            result = reader.cloud_pass(&manager, USER.into(), clock) => panic!("pass exited: {result:?}"),
            () = check => {},
        }
    })
    .await
    .unwrap();
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_held_reply_cannot_settle_recreated_cache() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
    let (step, replacement) = exchange(&reader, &pass, true, "cache wipe", async {
        server.page(b"cut", b"late", mixed()).await;
        let held = status(&mut server).await;
        db.clear_principal(USER).unwrap();
        dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
        let replacement = read(&db, JOB);
        assert_ne!(replacement.cache_incarnation, pass.incarnation);
        held.send(answer(succeeded(Some(PHOTO)), true)).unwrap();
        replacement
    })
    .await;
    assert!(step.is_err());
    assert_eq!(read(&db, JOB), replacement);
    assert_eq!(
        db.outgoing_action_evidence(USER, &replacement.source, JOB)
            .unwrap(),
        None
    );
    assert!(reader.position(&pass).await.is_err());
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_rejects_unowned_unmatched_and_malformed_page_before_lookup() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    dispatch(
        &db,
        "owned",
        SELF,
        a::SET_PROFILE_PHOTO,
        p::SetProfilePhotoRequest {
            request_id: OTHER.into(),
            ..original()
        },
    );
    let before = read(&db, "owned");
    for entry in [
        hint(UUID, 1),
        hint(OTHER, 0),
        hint(&OTHER.to_uppercase(), 1),
    ] {
        let (step, ()) = exchange(
            &reader,
            &pass,
            true,
            "invalid hint",
            server.page(b"cut", b"bad", vec![sibling(), entry]),
        )
        .await;
        assert!(step.is_err());
        assert_eq!(read(&db, "owned"), before);
    }
    dispatch(&db, JOB, "target:user:43", a::SET_PROFILE_PHOTO, original());
    let before = read(&db, JOB);
    let (step, ()) = exchange(
        &reader,
        &pass,
        true,
        "foreign owner",
        server.page(b"cut", b"bad", mixed()),
    )
    .await;
    assert!(step.is_err());
    assert_eq!(read(&db, JOB), before);
    assert_eq!(
        pass.position(&db, &deployment).unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    let mut ambiguous = hint(UUID, 1).encode_to_vec();
    ambiguous.extend(hint(OTHER, 2).encode_to_vec());
    assert!(decode_entry(&ambiguous).is_err());
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_malformed_and_superseded_status_leave_mixed_page_unapplied() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
    let before = read(&db, JOB);
    let deployment = reader.recipient_deployment().await.unwrap();
    let manager = reader.live_mgr().await.unwrap();
    let body_reply = |photo| {
        Outcome::Payload(
            p::GetProfilePhotoUpdateResponse {
                photo_update: Some(succeeded(Some(PHOTO))),
                photo: Some(photo),
            }
            .encode_to_vec(),
        )
    };
    let withheld = succeeded(None);
    let rejected = |status| Some(answer(status, false));
    let thumbnail = |width, height| {
        Some(body_reply(p::ProfilePhoto {
            thumbnail: Some(p::Thumbnail {
                file_id: MAIN + 2,
                width,
                height,
            }),
            ..original_photo()
        }))
    };
    for (case, payload) in [
        Some(Outcome::Payload(vec![0x0a, 0x80])),
        rejected(succeeded(Some(MAIN))),
        rejected(p::ProfilePhotoUpdate {
            request_id: OTHER.into(),
            ..withheld.clone()
        }),
        rejected(p::ProfilePhotoUpdate {
            revision: 2,
            ..withheld.clone()
        }),
        rejected(p::ProfilePhotoUpdate {
            gallery_revision: 6,
            ..withheld.clone()
        }),
        rejected(p::ProfilePhotoUpdate {
            photo_id: Some(PHOTO),
            ..withheld.clone()
        }),
        Some(answer(withheld, true)),
        Some(body_reply(p::ProfilePhoto {
            user_id: 43,
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            file_id: MAIN + 1,
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            photo_id: PHOTO - 1,
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            metadata: None,
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            metadata: original_photo()
                .metadata
                .map(|m| p::ImageMetadata { width: 0, ..m }),
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            thumbnail: Some(Default::default()),
            ..original_photo()
        })),
        thumbnail(3, 3), // More pixels than the 2x2 main.
        thumbnail(3, 1), // Fewer pixels, but one axis is upscaled.
        thumbnail(2, 2), // Equal pixels.
        thumbnail(2, 1), // Neither axis is upscaled, but the aspect ratio changed.
        Some(body_reply(p::ProfilePhoto {
            inline_preview: Some(Default::default()),
            ..original_photo()
        })),
        Some(body_reply(p::ProfilePhoto {
            created_at: Some(Default::default()),
            ..original_photo()
        })),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        let phase = format!("malformed case {case}");
        let (step, ()) = exchange(&reader, &pass, true, &phase, async {
            server.page(b"cut", b"bad", mixed()).await;
            let held = status(&mut server).await;
            let payload = if let Some(payload) = payload {
                payload
            } else {
                let g = reader.call_generation.as_ref().unwrap();
                let revision = manager.action_hint_revision();
                crate::service_catalog::route_domain_hints(
                    &reader,
                    g,
                    &[hint(UUID, 4), hint(UUID, 4)],
                )
                .await
                .unwrap();
                assert_eq!(manager.action_hint_revision(), revision + 1);
                answer(succeeded(Some(PHOTO)), true)
            };
            held.send(payload).unwrap();
        })
        .await;
        assert!(
            matches!(step, Err(TinkleError::Codec(_))),
            "case {case}: expected status rejection"
        );
        assert_eq!(read(&db, JOB), before);
        assert_eq!(
            db.outgoing_action_evidence(USER, &before.source, JOB)
                .unwrap(),
            None
        );
        assert_eq!(retained(&client).await, None);
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    }
    let fresh = p::ProfilePhotoUpdate {
        revision: 4,
        ..succeeded(None)
    };
    let (step, ()) = exchange(&reader, &pass, true, "retry", async {
        server
            .page(b"cut", b"next", vec![hint(UUID, 4), hint(UUID, 3)])
            .await;
        status(&mut server)
            .await
            .send(answer(fresh.clone(), false))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(retained(&client).await, Some(fresh));
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_not_found_and_permission_denied_preserve_job_and_checkpoint() {
    use syntra_core::{proto::RpcError, ErrorCode};

    for code in [ErrorCode::NotFound, ErrorCode::PermissionDenied] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let deployment = reader.recipient_deployment().await.unwrap();
        dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
        let before = read(&db, JOB);
        let (step, ()) = exchange(&reader, &pass, true, "denied status", async {
            server.page(b"cut", b"denied", mixed()).await;
            status(&mut server)
                .await
                .send(Outcome::Error(RpcError {
                    code: code as i32,
                    message: "status unavailable".into(),
                }))
                .unwrap();
        })
        .await;
        assert!(matches!(step, Err(error) if error.code() == code));
        assert_eq!(read(&db, JOB), before);
        assert_eq!(
            db.outgoing_action_evidence(USER, &before.source, JOB)
                .unwrap(),
            None
        );
        assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(b"cut".as_slice())
        );
        server.close(client).await;
    }
}

#[tokio::test]
async fn recipient_tag_43_second_dispatched_uuid_claim_blocks_commit() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
    let first = read(&db, JOB);
    // Seed competing storage evidence independently of the SDK's enqueue guard.
    let second = OutgoingJob {
        job_id: "second-claim".into(),
        payload: p::SetProfilePhotoRequest {
            expected_revision: 6,
            ..original()
        }
        .encode_to_vec(),
        state: S::ActionPrepared,
        revision: 0,
        ..first.clone()
    };
    db.insert_outgoing(USER, &second).unwrap();
    assert_ne!(first.payload, second.payload);
    assert_eq!(second.state, S::ActionPrepared);
    let (step, ()) = exchange(&reader, &pass, true, "duplicate claim", async {
        server.page(b"cut", b"duplicate", mixed()).await;
        let held = status(&mut server).await;
        // The prepared row was not eligible when the worker selected the first job.
        assert!(db
            .transition_outgoing_action(USER, &second, S::ActionDispatching, &[], None)
            .unwrap());
        held.send(answer(succeeded(Some(PHOTO)), true)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, JOB), first);
    let second = read(&db, &second.job_id);
    assert_eq!(second.state, S::ActionDispatching);
    assert!(second.response.is_empty());
    for job in [first, second] {
        assert_eq!(
            db.outgoing_action_evidence(USER, &job.source, &job.job_id)
                .unwrap(),
            None
        );
    }
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_rollback_reopen_and_reset_keep_evidence_private() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile-recipient");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, original());
    let before = read(&db, JOB);
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (step, ()) = exchange(&reader, &pass, true, "checkpoint rollback", async {
        server.page(b"cut", b"bad", mixed()).await;
        status(&mut server)
            .await
            .send(answer(succeeded(Some(PHOTO)), true))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(read(&db, JOB), before);
    assert_eq!(
        db.outgoing_action_evidence(USER, &before.source, JOB)
            .unwrap(),
        None
    );
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    server.close(client).await;
    drop((reader, db));

    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    assert_eq!(retained(&client).await, None);
    for (phase, after, next, id) in [
        (
            "reopen and disclose",
            b"cut".as_slice(),
            b"disclosed".as_slice(),
            Some(PHOTO),
        ),
        ("withhold identity", b"disclosed", b"next", None),
    ] {
        let disclosed = id.is_some();
        let (step, ()) = exchange(&reader, &pass, true, phase, async {
            let updates = if disclosed {
                mixed()
            } else {
                vec![hint(UUID, 3)]
            };
            server.page(after, next, updates).await;
            status(&mut server)
                .await
                .send(answer(succeeded(id), disclosed))
                .unwrap();
        })
        .await;
        if disclosed {
            assert!(matches!(step, Ok(Step::Rescan)));
            assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), vec![61]);
            assert_bodyless(&db);
            reader
                .finish_recipient_scan(reader.position(&pass).await.unwrap())
                .await
                .unwrap();
        } else {
            assert!(matches!(step, Ok(Step::Done)));
        }
        assert_eq!(retained(&client).await, Some(succeeded(id)));
    }
    let (step, ()) = exchange(&reader, &pass, false, "server reset", async {
        let held = server
            .request(
                LIST_UPDATES,
                p::ListUpdatesRequest {
                    after_checkpoint: b"next".as_slice().into(),
                    limit: LIMIT,
                },
            )
            .await;
        let response = p::ListUpdatesResponse {
            result: Some(p::list_updates_response::Result::ResetRequired(
                p::UpdateResetRequired {
                    baseline: Some(p::UpdateState {
                        checkpoint: b"reset".as_slice().into(),
                    }),
                },
            )),
        };
        held.send(Outcome::Payload(response.encode_to_vec()))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Rescan)));
    let build = reader.position(&pass).await.unwrap();
    assert!(build.pending() == Pending::Build && build.checkpoint().is_none());
    assert!(matches!(
        reader.update_step(&pass, false).await,
        Ok(Step::Scan)
    ));
    let withheld = read(&db, JOB);
    assert_eq!(retained(&client).await, Some(succeeded(None)));
    assert_bodyless(&db);
    server.close(client).await;
    drop((reader, db));

    let db = open();
    // Do not use start(): it intentionally seeds an initial cut when no checkpoint is exposed.
    let (client, mut server) = connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
    pass.begin(&db).unwrap();
    let manager = reader.live_mgr().await.unwrap();
    let (build, _) = reader
        .begin_updates(&pass, &manager)
        .await
        .unwrap()
        .unwrap();
    assert!(build.pending() == Pending::Build);
    assert_eq!(build.checkpoint(), None);
    let revision = reader.call_generation.as_ref().unwrap().dialogs.revision();
    let (scan, ()) = tokio::join!(
        reader.cloud_discover(&pass, DialogScan::default(), revision, 0),
        async {
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(vec![]))
                .unwrap();
        }
    );
    assert!(scan.unwrap().is_none());
    let build = reader.position(&pass).await.unwrap();
    let (released, ()) = tokio::join!(
        reader.finish_recipient_scan_at(build, revision),
        super::super::benefits_tests::empty_inventory(&mut server)
    );
    released.unwrap();
    for (next, id) in [(b"bad".as_slice(), Some(PHOTO - 1)), (b"fresh", None)] {
        let (step, ()) = exchange(&reader, &pass, true, "post-reset status", async {
            server.page(b"reset", next, vec![hint(UUID, 3)]).await;
            status(&mut server)
                .await
                .send(answer(succeeded(id), false))
                .unwrap();
        })
        .await;
        assert_eq!(step.is_ok(), id.is_none());
        assert_eq!(read(&db, JOB), withheld);
        assert_eq!(retained(&client).await, Some(succeeded(None)));
        assert_eq!(
            db.outgoing_action_evidence(USER, &withheld.source, JOB)
                .unwrap(),
            Some(succeeded(Some(PHOTO)).encode_to_vec())
        );
        let checkpoint = if id.is_none() { b"fresh" } else { b"reset" };
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(checkpoint.as_slice())
        );
    }
    let (step, ()) = exchange(&reader, &pass, true, "competing reset", async {
        server.page(b"fresh", b"late", mixed()).await;
        let held = status(&mut server).await;
        // A competing reset owns the position before the old disclosure arrives.
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, Transition::Reset(b"new-reset"), || true)
            .unwrap();
        held.send(answer(succeeded(Some(PHOTO)), true)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert!(reader.position(&pass).await.unwrap().pending() == Pending::Build);
    assert_eq!(read(&db, JOB), withheld);
    assert_eq!(retained(&client).await, Some(succeeded(None)));
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    server.close(client).await;
}

#[tokio::test]
async fn recipient_tag_43_noop_selection_preserves_original_cas_and_rechecks_unchanged_receipt() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let request = original();
    let noop = p::ProfilePhotoUpdate {
        gallery_revision: request.expected_revision,
        ..succeeded(Some(PHOTO))
    };
    dispatch(&db, JOB, SELF, a::SET_PROFILE_PHOTO, request.clone());
    let (step, ()) = exchange(&reader, &pass, true, "no-op status", async {
        server.page(b"cut", b"next", vec![hint(UUID, 3)]).await;
        status(&mut server)
            .await
            .send(answer(noop.clone(), true))
            .unwrap();
    })
    .await;
    assert!(matches!(step, Ok(Step::Done)));
    let job = read(&db, JOB);
    assert_eq!(job.state, S::ActionSucceeded);
    assert_eq!(job.payload, request.encode_to_vec());
    let receipt = p::SetProfilePhotoResponse::decode(job.response.as_slice()).unwrap();
    assert_eq!(receipt.gallery_revision, request.expected_revision);
    assert!(receipt.photo.is_none() && receipt.updates.is_empty());
    assert_eq!(receipt.photo_update.as_ref(), Some(&noop));

    let (step, ()) = exchange(&reader, &pass, true, "discarded job", async {
        server.page(b"next", b"late", mixed()).await;
        let held = status(&mut server).await;
        assert!(db.discard_outgoing(USER, &job.source, JOB).unwrap());
        held.send(answer(noop, false)).unwrap();
    })
    .await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert!(db.outgoing(USER, &job.source, JOB).unwrap().is_none());
    assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    server.close(client).await;
}
