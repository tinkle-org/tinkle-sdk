use super::*;
#[path = "profile_lookup.rs"]
mod profile_lookup;
#[path = "profile_write.rs"]
mod profile_write;
use crate::photo_replacement::{
    PhotoTarget, ProfilePhotoOrigin as Origin, ProfilePhotoProgress as Progress,
    ProfilePhotoState as State,
};
use crate::session_review_tests::mutation_response as wire;
use futures_util::FutureExt;
use tinkle_sdk_schema::methods::accountservice::{
    CANCEL_PROFILE_PHOTO_UPDATE as CANCEL, GET_PROFILE_PHOTO_UPDATE as GET,
    SET_PROFILE_PHOTO as SET,
};

// The local job ID is deliberately not the wire selector.
const JOB: &str = "aaaaaaaa-2222-4222-8222-222222222222";
const OTHER: &str = "bbbbbbbb-3333-4333-8333-333333333333";
const USER: &str = "user:42";

async fn run(test: impl AsyncFnOnce(&Sending<'_>, &Storage, Origin<'_>, &mut Requests)) {
    // Leave capacity in the process-wide send worker pool for the other host tests.
    static ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    let _permit = ADMISSION.acquire().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    // Save the writer's evidence before reopening, not from the adopting client.
    let writer = Storage::open(path).unwrap();
    let database = writer.authored_cache_identity().unwrap();
    let incarnation = writer.principal_cache_incarnation(USER).unwrap();
    let trust = support::trust();
    let mut port = 0;
    let storage = Storage::open_existing(path, &database).unwrap();
    let (client, host, mut calls) = connect_with(storage, |cfg| port = cfg.primary_port).await;
    let origin = Origin {
        owner: 42,
        trust: &trust,
        endpoint: ("127.0.0.1", port),
        wire_epoch: env!("TINKLE_SCHEMA_WIRE_ID"),
        database: &database,
        incarnation,
    };
    let result = std::panic::AssertUnwindSafe(tokio::time::timeout(
        Duration::from_secs(5),
        Box::pin(test(&client.sending(), &writer, origin, &mut calls)),
    ))
    .catch_unwind()
    .await;
    // Release a held host reply even if the test timed out on an unexpected call.
    let mut unexpected = false;
    while calls.try_recv().is_ok() {
        unexpected = true;
    }
    client.close().await;
    host.close().await;
    match result {
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(done) => done.expect("profile operation stalled or sent an unexpected RPC"),
    }
    assert!(!unexpected && calls.is_empty(), "unexpected profile RPC");
}

fn recorded() -> Vec<u8> {
    // Put the UUID before the source so a decode/re-encode would change the request.
    let request = profile_request();
    let bytes = wire::joined([
        wire::message(3, request.request_id.as_bytes()),
        wire::scalar(2, request.expected_revision),
        wire::message(1, request.source.as_ref().unwrap().encode_to_vec()),
    ]);
    assert!(bytes != request.encode_to_vec());
    bytes
}

fn status(state: i32, revision: u64) -> p::ProfilePhotoUpdate {
    p::ProfilePhotoUpdate {
        request_id: profile_request().request_id,
        state,
        revision,
        ..Default::default()
    }
}

fn terminal(state: i32, revision: u64) -> p::ProfilePhotoUpdate {
    p::ProfilePhotoUpdate {
        retain_until: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
        ..status(state, revision)
    }
}

fn lookup(status: p::ProfilePhotoUpdate) -> Outcome {
    Outcome::Payload(
        p::GetProfilePhotoUpdateResponse {
            photo_update: Some(status),
            photo: None,
        }
        .encode_to_vec(),
    )
}

async fn exchange<T: std::fmt::Debug>(
    calls: &mut Requests,
    operation: impl Future<Output = Result<T, SendError>>,
    method: &str,
    payload: &[u8],
    outcome: Outcome,
) -> Result<T, SendError> {
    let mut attempt = Box::pin(operation);
    let (call, reply) = tokio::select! {
        call = calls.recv() => call.unwrap(),
        result = &mut attempt => panic!("{method} did not dispatch: {result:?}"),
    };
    assert_eq!(call.method, method);
    assert!(
        call.payload == payload,
        "{method} changed the recorded bytes"
    );
    reply.send(outcome).unwrap();
    attempt.await
}

#[tokio::test]
async fn profile_raw_enqueue_rejects_merged_fields_without_claiming_a_key() {
    run(async |sending, _, _, calls| {
        let request = profile_request();
        let original = recorded();
        let enqueue = |bytes| sending.enqueue_action_raw(JOB.into(), SET.into(), bytes);
        let source = request.source.as_ref().unwrap();
        let duplicate_main = wire::joined([wire::scalar(1, 50), source.encode_to_vec()]);
        let duplicate_width = wire::joined([
            wire::scalar(1, 3),
            source.metadata.as_ref().unwrap().encode_to_vec(),
        ]);
        let nested = |source| {
            wire::joined([
                wire::message(1, source),
                wire::scalar(2, request.expected_revision),
                wire::message(3, &request.request_id),
            ])
        };
        for bytes in [
            wire::joined([wire::message(3, OTHER), original.clone()]),
            wire::joined([wire::scalar(2, 6), original.clone()]),
            wire::joined([wire::message(1, source.encode_to_vec()), original.clone()]),
            nested(duplicate_main),
            nested(wire::joined([
                wire::scalar(1, 9),
                wire::message(2, duplicate_width),
            ])),
        ] {
            assert_eq!(p::SetProfilePhotoRequest::decode(&*bytes).unwrap(), request);
            assert!(matches!(
                enqueue(bytes).await,
                Err(SendError::InvalidRequest)
            ));
        }
        assert!(sending.jobs().await.unwrap().is_empty());
        let job = enqueue(original.clone()).await.unwrap();
        assert_eq!(job.payload, original);
        assert_eq!(enqueue(original).await.unwrap(), job);
        assert!(matches!(
            enqueue(request.encode_to_vec()).await,
            Err(SendError::Conflict)
        ));
        assert!(calls.is_empty());
    })
    .await;
}

#[tokio::test]
async fn profile_ambiguous_rows_never_dispatch_or_select_an_outcome() {
    run(async |sending, writer, _, calls| {
        let first = sending
            .enqueue_profile_photo(JOB.into(), profile_request())
            .await
            .unwrap();
        // Inject competing evidence independently of the SDK writer.
        let mut rival = first.clone();
        rival.job_id = OTHER.into();
        rival.payload = wire::joined([wire::message(3, OTHER), recorded()]);
        writer.insert_outgoing(USER, &rival).unwrap();
        let submit = |id: &str| sending.resume(id.into(), SendRetry::Never, None);
        assert!(matches!(
            submit(OTHER).await,
            Err(SendError::InvalidRequest)
        ));
        assert!(matches!(submit(JOB).await, Err(SendError::Conflict)));
        assert_eq!(sending.get(OTHER.into()).await.unwrap(), rival);
        assert!(sending.discard(OTHER.into()).await.unwrap());

        let mut changed = profile_request();
        changed.expected_revision += 1;
        rival.payload = changed.encode_to_vec();
        writer.insert_outgoing(USER, &rival).unwrap();
        assert!(writer
            .transition_outgoing_action(USER, &first, OutgoingState::ActionDispatching, &[], None)
            .unwrap());
        let dispatched = sending.get(JOB.into()).await.unwrap();
        assert!(matches!(submit(OTHER).await, Err(SendError::Conflict)));
        assert!(matches!(
            sending.get_profile_photo_update(JOB.into(), None).await,
            Err(SendError::Conflict)
        ));
        assert!(matches!(
            sending.cancel_profile_photo_update(JOB.into(), None).await,
            Err(SendError::Conflict)
        ));
        assert_eq!(sending.get(JOB.into()).await.unwrap(), dispatched);
        assert_eq!(sending.get(OTHER.into()).await.unwrap(), rival);
        assert!(calls.is_empty());
    })
    .await;
}

#[tokio::test]
async fn profile_enqueue_excludes_aliases_of_adopted_and_terminal_work() {
    run(async |sending, _, origin, calls| {
        let bytes = recorded();
        let pending = sending
            .adopt_profile_photo(origin, JOB.into(), bytes.clone(), Progress::Pending(1))
            .await
            .unwrap();
        let reject_aliases = async || {
            let retained = sending.get(JOB.into()).await.unwrap();
            let raw = |id: &str| sending.enqueue_action_raw(id.into(), SET.into(), bytes.clone());
            assert_eq!(raw(JOB).await.unwrap(), retained);
            assert!(matches!(raw(OTHER).await, Err(SendError::Conflict)));
            let mut changed = profile_request();
            changed.expected_revision += 1;
            assert!(matches!(
                sending.enqueue_profile_photo(OTHER.into(), changed).await,
                Err(SendError::Conflict)
            ));
            let mut changed = profile_request();
            changed.source.as_mut().unwrap().file_id += 1;
            let command = VisualAction::SetProfilePhoto(changed);
            assert!(matches!(
                sending
                    .enqueue_visual_action(42, OTHER.into(), command)
                    .await,
                Err(SendError::Conflict)
            ));
            assert_eq!(sending.get(JOB.into()).await.unwrap(), retained);
            assert_eq!(sending.jobs().await.unwrap().len(), 1);
        };
        reject_aliases().await;
        let selector = profile_request().query(false);
        let reply = lookup(terminal(5, 2));
        let result = exchange(calls, pending.check(), GET, &selector, reply).await;
        assert_eq!(result.unwrap(), State::Canceled);
        reject_aliases().await;
        let mut distinct = profile_request();
        distinct.request_id = OTHER.into();
        sending
            .enqueue_profile_photo(OTHER.into(), distinct)
            .await
            .unwrap();
        assert!(calls.is_empty());
    })
    .await;
}

#[tokio::test]
async fn profile_rejects_invalid_thumbnail_before_binding_the_intent() {
    run(async |sending, _, _, _| {
        let mut request = profile_request();
        let source = request.source.as_mut().unwrap();
        let metadata = source.metadata.as_mut().unwrap();
        metadata.width = 5;
        metadata.height = 3;
        for (width, height) in [(5, 3), (6, 1), (3, 1), (3, 2)] {
            request.source.as_mut().unwrap().thumbnail = Some(p::ThumbnailSource {
                file_id: 10,
                width,
                height,
            });
            let result = sending
                .enqueue_profile_photo(JOB.into(), request.clone())
                .await;
            if (width, height) == (3, 2) {
                assert_eq!(result.unwrap().payload, request.encode_to_vec());
            } else {
                assert!(matches!(result, Err(SendError::InvalidRequest)));
                assert!(sending.jobs().await.unwrap().is_empty());
            }
        }
    })
    .await;
}

#[tokio::test]
async fn profile_rejects_main_file_as_bodyless_identity_on_set_cancel_and_lookup() {
    run(async |sending, writer, _, calls| {
        let request = profile_request();
        let invalid = p::ProfilePhotoUpdate {
            photo_id: Some(request.source.as_ref().unwrap().file_id),
            reference_withheld: Some(false),
            gallery_revision: 8,
            ..terminal(3, 2)
        };
        let selector = request.query(false);
        let job = sending
            .enqueue_profile_photo(JOB.into(), request)
            .await
            .unwrap();
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &job.payload);
        let set =
            Outcome::Payload(p::SetProfilePhotoResponse::retain(invalid.clone()).encode_to_vec());
        let prepared = inspect().await.unwrap();
        let result = exchange(calls, prepared.retry(), SET, &job.payload, set).await;
        assert!(matches!(result, Err(SendError::InvalidRequest)));
        let snapshot = || {
            writer
                .profile_photo_snapshot(USER, &job.source, JOB)
                .unwrap()
                .unwrap()
        };
        let before = snapshot();
        assert_eq!(before.0.state, OutgoingState::ActionUnconfirmed);
        assert!(before.0.response.is_empty() && before.1.is_none());
        let cancel = Outcome::Payload(
            p::CancelProfilePhotoUpdateResponse {
                photo_update: Some(invalid.clone()),
                updates: vec![profile_reply_addition(51)],
            }
            .encode_to_vec(),
        );
        let uncertain = inspect().await.unwrap();
        let result = exchange(calls, uncertain.cancel(), CANCEL, &selector, cancel).await;
        assert!(matches!(result, Err(SendError::InvalidRequest)));
        assert!(writer
            .cached_message_ids(USER, "target:room:7")
            .unwrap()
            .is_empty());
        assert_eq!(snapshot(), before);
        let uncertain = inspect().await.unwrap();
        let result = exchange(calls, uncertain.check(), GET, &selector, lookup(invalid)).await;
        assert!(matches!(result, Err(SendError::InvalidRequest)));
        assert_eq!(snapshot(), before);
    })
    .await;
}

#[tokio::test]
async fn profile_prepared_dispatch_rejects_changed_owner_source_key_or_revision() {
    run(async |sending, writer, origin, calls| {
        let request = profile_request();
        let command = VisualAction::SetProfilePhoto;
        let prepared = sending
            .enqueue_visual_action(42, JOB.into(), command(request.clone()))
            .await
            .unwrap();
        let source = origin.trust.outbox_namespace();
        let snapshot = || writer.profile_photo_snapshot(USER, &source, JOB).unwrap();
        let before = snapshot().unwrap();
        assert_eq!(before.0.payload, request.encode_to_vec());
        assert_eq!(before.0.target_key, "target:user:42");
        assert_eq!(before.0.cache_incarnation, origin.incarnation);
        assert_eq!(before.0.state, OutgoingState::ActionPrepared);
        assert!(before.1.is_none() && calls.is_empty());
        let dispatch = |owner, revision, intent| {
            sending.dispatch_visual_action(owner, JOB.into(), revision, command(intent))
        };
        let rev = prepared.revision;
        assert!(matches!(
            dispatch(43, rev, request.clone()).await,
            Err(SendError::ScopeChanged)
        ));
        let mut changed = request.clone();
        changed.source.as_mut().unwrap().file_id += 1;
        for (revision, intent) in [
            (rev, changed),
            (rev + 1, request.clone()),
            (
                rev,
                p::SetProfilePhotoRequest {
                    request_id: OTHER.into(),
                    ..request.clone()
                },
            ),
            (
                rev,
                p::SetProfilePhotoRequest {
                    expected_revision: request.expected_revision + 1,
                    ..request.clone()
                },
            ),
        ] {
            assert!(matches!(
                dispatch(42, revision, intent).await,
                Err(SendError::Conflict)
            ));
        }
        assert_eq!(snapshot().unwrap(), before);
        assert!(calls.is_empty());
        let accepted = p::ProfilePhotoUpdate {
            gallery_revision: request.expected_revision,
            photo_id: Some(73),
            reference_withheld: Some(false),
            ..terminal(3, 1)
        };
        let receipt = p::SetProfilePhotoRequest::receipt(accepted.clone());
        let result = exchange(
            calls,
            dispatch(42, rev, request),
            SET,
            &before.0.payload,
            Outcome::Payload(receipt.clone()),
        )
        .await;
        assert_eq!(result.unwrap().state, OutgoingState::ActionSucceeded);
        let (job, evidence) = snapshot().unwrap();
        assert_eq!(job.response, receipt);
        assert_eq!(evidence, Some(accepted.encode_to_vec()));
    })
    .await;
}

#[tokio::test]
async fn profile_pending_and_canceled_keep_the_selected_gallery_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("gallery.db").to_str().unwrap()).unwrap();
    let (client, host, mut calls) = connect_fixture(db, |_| {}, true).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let sending = client.sending();
        let generation = client.session_generation().unwrap();
        let profile = generation.profile.get().unwrap();
        let key = profile.account_digest();
        let db = client.sqlite_storage().unwrap();
        db.commit_preferences(
            &db.preference_snapshot(USER, &key).unwrap(),
            "fixture",
            &[tinkle_sdk_storage::preferences::Value {
                slot: 11,
                payload: wire::joined([
                    wire::scalar(1, 7),
                    wire::scalar(2, 41),
                    wire::scalar(3, 41),
                ]),
                gallery_revision: Some(7),
            }],
        )
        .unwrap();
        let before = db.preference_snapshot(USER, &key).unwrap();
        let unchanged = async || {
            profile.withdrawals.ready().await.unwrap();
            db.check_preference_slot(&before, 11).unwrap();
            let local = client
                .account()
                .local_owner_photo_gallery(42)
                .await
                .unwrap()
                .unwrap()
                .value;
            assert_eq!(
                (local.revision, local.selected, local.ids),
                (7, 41, vec![41])
            );
        };
        unchanged().await;
        let request = profile_request();
        let bytes = request.encode_to_vec();
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &bytes);
        sending
            .enqueue_profile_photo(JOB.into(), request.clone())
            .await
            .unwrap();
        assert!(matches!(
            inspect().await.unwrap().cancel().await,
            Err(SendError::Conflict)
        ));
        inspect().await.unwrap().discard().await.unwrap();
        assert!(matches!(inspect().await, Err(SendError::NotFound)));
        assert!(calls.is_empty());

        let job = sending
            .enqueue_profile_photo(OTHER.into(), request.clone())
            .await
            .unwrap();
        let inspect = || sending.local_profile_photo_operation(42, OTHER.into(), &bytes);
        let token = crate::CancelToken::new();
        token.cancel();
        let stopped = sending
            .resume(OTHER.into(), SendRetry::Never, Some(token))
            .await;
        assert_eq!(stopped.unwrap(), job);
        assert!(calls.is_empty());
        let prepared = inspect().await.unwrap();
        let pending =
            Outcome::Payload(p::SetProfilePhotoResponse::retain(status(1, 1)).encode_to_vec());
        let result = exchange(&mut calls, prepared.retry(), SET, &bytes, pending).await;
        assert_eq!(result.unwrap(), State::Pending);
        unchanged().await;
        assert!(!sending.discard(OTHER.into()).await.unwrap());
        assert!(matches!(
            inspect().await.unwrap().discard().await,
            Err(SendError::Conflict)
        ));

        let canceled = terminal(5, 2);
        let selector = request.query(true);
        let decision = p::CancelProfilePhotoUpdateResponse {
            photo_update: Some(canceled.clone()),
            updates: vec![],
        };
        let reply = || Outcome::Payload(decision.encode_to_vec());
        let pending = inspect().await.unwrap();
        let result = exchange(&mut calls, pending.cancel(), CANCEL, &selector, reply()).await;
        assert_eq!(result.unwrap(), State::Canceled);
        let fenced = sending.get(OTHER.into()).await.unwrap();
        assert_eq!(fenced.state, OutgoingState::ActionCanceled);
        assert_eq!(
            fenced.response,
            p::SetProfilePhotoRequest::receipt(canceled)
        );
        assert!(matches!(
            inspect().await.unwrap().cancel().await,
            Err(SendError::Conflict)
        ));
        let cancel = sending.cancel_profile_photo_update(OTHER.into(), None);
        let again = exchange(&mut calls, cancel, CANCEL, &selector, reply()).await;
        assert_eq!(again.unwrap(), fenced);
        unchanged().await;
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn profile_held_lookup_cannot_settle_a_recreated_owner_cache() {
    run(async |sending, writer, origin, calls| {
        let bytes = recorded();
        let selector = PhotoTarget::Profile.selector(&bytes).unwrap();
        let source = origin.trust.outbox_namespace();
        let database = origin.database;
        let operation = sending
            .adopt_profile_photo(origin, JOB.into(), bytes, Progress::Processing(2))
            .await
            .unwrap();
        let (result, ()) = tokio::join!(operation.check(), async {
            let (rpc, respond) = calls.recv().await.unwrap();
            assert_eq!(rpc.method, GET);
            assert_eq!(rpc.payload, selector);
            let (mut job, evidence) = writer
                .profile_photo_snapshot(USER, &source, JOB)
                .unwrap()
                .unwrap();
            writer.clear_principal(USER).unwrap();
            job.cache_incarnation = writer.principal_cache_incarnation(USER).unwrap();
            writer
                .adopt_profile_photo(
                    USER,
                    &job,
                    database,
                    evidence.as_deref(),
                    |_| false,
                    |_, _| false,
                    || true,
                )
                .unwrap();
            let reply = lookup(p::ProfilePhotoUpdate {
                photo_id: Some(73),
                reference_withheld: Some(false),
                gallery_revision: 8,
                ..terminal(3, 3)
            });
            respond.send(reply).unwrap();
        });
        assert!(matches!(result, Err(SendError::ScopeChanged)));
        let (job, evidence) = writer
            .profile_photo_snapshot(USER, &source, JOB)
            .unwrap()
            .unwrap();
        assert_eq!(job.state, OutgoingState::ActionProcessing);
        assert_eq!(evidence, Some(status(2, 2).encode_to_vec()));
    })
    .await;
}

#[tokio::test]
async fn profile_settlement_rechecks_uuid_after_dispatch_even_for_unchanged_replies() {
    for method in [SET, GET, CANCEL] {
        run(async |sending, writer, origin, calls| {
            let bytes = recorded();
            let source = origin.trust.outbox_namespace();
            if method == SET {
                sending
                    .enqueue_action_raw(JOB.into(), SET.into(), bytes.clone())
                    .await
                    .unwrap();
            } else {
                sending
                    .adopt_profile_photo(origin, JOB.into(), bytes.clone(), Progress::Processing(2))
                    .await
                    .unwrap();
            }
            let snapshot = || {
                writer
                    .profile_photo_snapshot(USER, &source, JOB)
                    .unwrap()
                    .unwrap()
            };
            let mut attempt = Box::pin(async {
                match method {
                    SET => sending.resume(JOB.into(), SendRetry::Never, None).await,
                    CANCEL => sending.cancel_profile_photo_update(JOB.into(), None).await,
                    _ => sending.get_profile_photo_update(JOB.into(), None).await,
                }
            });
            let (call, reply) = tokio::select! {
                call = calls.recv() => call.unwrap(),
                result = &mut attempt => panic!("no dispatch: {result:?}"),
            };
            assert_eq!(call.method, method);
            let expected = if method == SET {
                bytes
            } else {
                profile_request().query(method == CANCEL)
            };
            assert_eq!(call.payload, expected);
            let before = snapshot();
            let mut changed = profile_request();
            changed.expected_revision += 1;
            let rival = OutgoingJob {
                job_id: OTHER.into(),
                payload: changed.encode_to_vec(),
                state: OutgoingState::ActionPrepared,
                revision: 0,
                response: vec![],
                ..before.0.clone()
            };
            writer.insert_outgoing(USER, &rival).unwrap();
            let outcome = match method {
                SET => Outcome::Payload(
                    p::SetProfilePhotoResponse {
                        updates: vec![profile_reply_addition(51)],
                        ..p::SetProfilePhotoResponse::retain(status(1, 1))
                    }
                    .encode_to_vec(),
                ),
                CANCEL => Outcome::Payload(
                    p::CancelProfilePhotoUpdateResponse {
                        photo_update: Some(status(2, 2)),
                        updates: vec![profile_reply_addition(51)],
                    }
                    .encode_to_vec(),
                ),
                _ => lookup(terminal(5, 3)),
            };
            reply.send(outcome).unwrap();
            assert!(
                matches!(attempt.await, Err(SendError::Conflict)),
                "{method}"
            );
            assert_eq!(snapshot(), before);
            assert_eq!(sending.get(OTHER.into()).await.unwrap(), rival);
            assert!(writer
                .cached_message_ids(USER, "target:room:7")
                .unwrap()
                .is_empty());
        })
        .await;
    }
}

#[tokio::test]
async fn profile_generic_reduction_rejects_inconsistent_prior_state() {
    run(async |sending, writer, origin, calls| {
        let source = origin.trust.outbox_namespace();
        sending
            .adopt_profile_photo(origin, JOB.into(), recorded(), Progress::Pending(1))
            .await
            .unwrap();
        let snapshot = || {
            writer
                .profile_photo_snapshot(USER, &source, JOB)
                .unwrap()
                .unwrap()
        };
        let pending = status(1, 1);
        let processing = status(2, 2);
        let original = snapshot().0;
        assert!(matches!(
            reduce_action(&original, &profile_request(), &processing, None, false),
            Err(SendError::Conflict)
        ));
        for (display, evidence) in [
            (&pending, processing.encode_to_vec()),
            (&pending, status(1, 2).encode_to_vec()),
            (&processing, processing.encode_to_vec()),
            (&pending, pending.encode_to_vec().repeat(2)),
        ] {
            assert!(writer
                .transition_outgoing_action_with_evidence(
                    USER,
                    &snapshot().0,
                    OutgoingState::ActionPending,
                    &p::SetProfilePhotoRequest::receipt(display.clone()),
                    &evidence,
                )
                .unwrap());
            let before = snapshot();
            let result = reduce_action(
                &before.0,
                &profile_request(),
                &terminal(5, 3),
                before.1.as_deref(),
                false,
            );
            assert!(matches!(result, Err(SendError::Conflict)));
            assert!(matches!(
                sending.retained_profile_photo_update(JOB.into()).await,
                Err(SendError::Conflict)
            ));
            assert!(matches!(
                sending.cancel_profile_photo_update(JOB.into(), None).await,
                Err(SendError::Conflict)
            ));
            assert_eq!(snapshot(), before);
            assert!(calls.is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn profile_withheld_receipt_requires_exact_private_evidence() {
    run(async |sending, writer, origin, _| {
        let bytes = recorded();
        let source = origin.trust.outbox_namespace();
        sending
            .adopt_profile_photo(origin, JOB.into(), bytes.clone(), Progress::Pending(1))
            .await
            .unwrap();
        let hidden = p::ProfilePhotoUpdate {
            gallery_revision: 8,
            reference_withheld: Some(true),
            ..terminal(3, 2)
        };
        let disclosed = |id| p::ProfilePhotoUpdate {
            photo_id: Some(id),
            reference_withheld: Some(false),
            ..hidden.clone()
        };
        let response = p::SetProfilePhotoRequest::receipt(hidden.clone());
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &bytes);
        let install = |receipt: &[u8], evidence: &[u8]| {
            let job = writer.outgoing(USER, &source, JOB).unwrap().unwrap();
            assert!(writer
                .transition_outgoing_action_with_evidence(
                    USER,
                    &job,
                    OutgoingState::ActionSucceeded,
                    receipt,
                    evidence,
                )
                .unwrap());
        };
        let valid = disclosed(73).encode_to_vec();
        for invalid in [
            wire::joined([wire::scalar(5, 74), valid.clone()]),
            disclosed(profile_request().source.unwrap().file_id).encode_to_vec(),
        ] {
            install(&response, &invalid);
            assert!(matches!(inspect().await, Err(SendError::Conflict)));
            assert!(matches!(
                sending.retained_profile_photo_update(JOB.into()).await,
                Err(SendError::Conflict)
            ));
        }
        install(&response.repeat(2), &valid);
        assert!(matches!(
            sending.retained_profile_photo_update(JOB.into()).await,
            Err(SendError::InvalidRequest)
        ));
        install(&response, &valid);
        assert_eq!(inspect().await.unwrap().state(), State::Accepted);
        assert_eq!(
            sending
                .retained_profile_photo_update(JOB.into())
                .await
                .unwrap(),
            Some(hidden)
        );
    })
    .await;
}

#[tokio::test]
async fn profile_operation_same_id_replacement_blocks_stale_retry_and_discard() {
    run(async |sending, writer, _, _| {
        let original = sending
            .enqueue_profile_photo(JOB.into(), profile_request())
            .await
            .unwrap();
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &original.payload);
        let retry = inspect().await.unwrap();
        let discard = inspect().await.unwrap();
        assert_eq!(retry.state(), State::Prepared);
        assert_eq!(discard.state(), State::Prepared);

        // A different writer wins between inspection and use, reusing even the local revision.
        assert!(writer
            .discard_outgoing(USER, &original.source, JOB)
            .unwrap());
        let mut replacement = original.clone();
        let mut request = profile_request();
        request.source.as_mut().unwrap().file_id += 1;
        replacement.payload = request.encode_to_vec();
        writer.insert_outgoing(USER, &replacement).unwrap();
        assert!(matches!(retry.retry().await, Err(SendError::Conflict)));
        assert!(matches!(discard.discard().await, Err(SendError::Conflict)));
        assert!(matches!(inspect().await, Err(SendError::Conflict)));
        assert!(sending.get(JOB.into()).await.unwrap() == replacement);

        sending
            .local_profile_photo_operation(42, JOB.into(), &replacement.payload)
            .await
            .unwrap()
            .discard()
            .await
            .unwrap();
        assert!(matches!(
            sending.get(JOB.into()).await,
            Err(SendError::NotFound)
        ));
    })
    .await;
}

#[tokio::test]
async fn profile_operation_retries_exact_set_once_then_cancels_and_checks_original_selector() {
    run(async |sending, _, _, calls| {
        let bytes = recorded();
        let selector = PhotoTarget::Profile.selector(&bytes).unwrap();
        sending
            .enqueue_action_raw(JOB.into(), SET.into(), bytes.clone())
            .await
            .unwrap();
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &bytes);
        assert!(matches!(
            sending
                .local_profile_photo_operation(42, JOB.into(), &profile_request().encode_to_vec())
                .await,
            Err(SendError::Conflict)
        ));
        let prepared = inspect().await.unwrap();
        let stale = inspect().await.unwrap();
        assert_eq!(prepared.state(), State::Prepared);
        assert!(calls.is_empty());
        let pending =
            Outcome::Payload(p::SetProfilePhotoResponse::retain(status(1, 1)).encode_to_vec());
        let result = exchange(calls, prepared.retry(), SET, &bytes, pending).await;
        assert_eq!(result.unwrap(), State::Pending);
        assert!(matches!(stale.retry().await, Err(SendError::Conflict)));
        assert!(matches!(
            inspect().await.unwrap().retry().await,
            Err(SendError::Conflict)
        ));

        let cancel = p::CancelProfilePhotoUpdateResponse {
            photo_update: Some(status(2, 2)),
            updates: vec![],
        };
        let pending = inspect().await.unwrap();
        let result = exchange(
            calls,
            pending.cancel(),
            CANCEL,
            &selector,
            Outcome::Payload(cancel.encode_to_vec()),
        )
        .await;
        assert_eq!(result.unwrap(), State::Processing);
        let accepted = p::ProfilePhotoUpdate {
            gallery_revision: 8,
            reference_withheld: Some(true),
            ..terminal(3, 3)
        };
        let processing = inspect().await.unwrap();
        let result = exchange(
            calls,
            processing.check(),
            GET,
            &selector,
            lookup(accepted.clone()),
        )
        .await;
        assert_eq!(result.unwrap(), State::Accepted);
        let terminal = inspect().await.unwrap();
        assert_eq!(terminal.state(), State::Accepted);
        assert!(matches!(terminal.retry().await, Err(SendError::Conflict)));
        assert!(matches!(
            inspect().await.unwrap().cancel().await,
            Err(SendError::Conflict)
        ));
        let job = sending.get(JOB.into()).await.unwrap();
        assert!(job.payload == bytes);
        assert_eq!(job.revision, 4);
        assert_eq!(
            profile_request().submitted(&job.response).unwrap(),
            accepted
        );
    })
    .await;
}

#[tokio::test]
async fn profile_operation_adopts_unconfirmed_and_pending_idempotently_without_sending() {
    for (progress, expected, retained) in [
        (Progress::Unconfirmed, State::Unconfirmed, None),
        (Progress::Pending(5), State::Pending, Some(status(1, 5))),
    ] {
        run(async |sending, writer, origin, _| {
            let bytes = recorded();
            let source = origin.trust.outbox_namespace();
            let snapshot = || writer.profile_photo_snapshot(USER, &source, JOB).unwrap();
            assert!(snapshot().is_none());
            let adopt = || {
                sending.adopt_profile_photo(
                    Origin { ..origin },
                    JOB.into(),
                    bytes.clone(),
                    progress,
                )
            };
            let adopted = adopt().await.unwrap();
            assert_eq!(adopted.state(), expected);
            let (job, evidence) = snapshot().unwrap();
            assert!(job.payload == bytes);
            assert_eq!(job.revision, 1);
            assert!(job.last_outcome.is_none());
            assert!(evidence == retained.as_ref().map(Message::encode_to_vec));
            if let Some(status) = retained {
                assert_eq!(job.state, OutgoingState::ActionPending);
                assert!(job.response == p::SetProfilePhotoResponse::retain(status).encode_to_vec());
            } else {
                assert_eq!(job.state, OutgoingState::ActionUnconfirmed);
                assert!(job.response.is_empty());
            }
            assert!(matches!(adopted.retry().await, Err(SendError::Conflict)));
            assert_eq!(adopt().await.unwrap().state(), expected);
            let local = sending
                .local_profile_photo_operation(42, JOB.into(), &bytes)
                .await
                .unwrap();
            assert_eq!(local.state(), expected);
            assert!(matches!(local.discard().await, Err(SendError::Conflict)));
            assert!(snapshot() == Some((job, evidence)));
        })
        .await;
    }
}

#[tokio::test]
async fn profile_operation_declines_wrong_provenance_and_invalid_progress_without_claiming_id() {
    run(async |sending, _, origin, _| {
        let mut other = support::trust();
        other.server_key_id += 1;
        for wrong in [
            Origin {
                owner: 43,
                ..origin
            },
            Origin {
                trust: &other,
                ..origin
            },
            Origin {
                endpoint: ("localhost", origin.endpoint.1),
                ..origin
            },
            Origin {
                endpoint: (origin.endpoint.0, 1),
                ..origin
            },
            Origin {
                wire_epoch: "older-wire",
                ..origin
            },
            Origin {
                database: "",
                ..origin
            },
            Origin {
                database: "another-cache",
                ..origin
            },
            Origin {
                incarnation: origin.incarnation + 1,
                ..origin
            },
        ] {
            let result = sending
                .adopt_profile_photo(wrong, JOB.into(), recorded(), Progress::Unconfirmed)
                .await;
            assert!(matches!(result, Err(SendError::ScopeChanged)));
        }
        for progress in [Progress::Pending(0), Progress::Processing(0)] {
            let result = sending
                .adopt_profile_photo(Origin { ..origin }, JOB.into(), recorded(), progress)
                .await;
            assert!(matches!(result, Err(SendError::InvalidRequest)));
        }
        assert!(sending.jobs().await.unwrap().is_empty());
        let valid = sending
            .adopt_profile_photo(origin, JOB.into(), recorded(), Progress::Processing(2))
            .await
            .unwrap();
        assert_eq!(valid.state(), State::Processing);
    })
    .await;
}

#[tokio::test]
async fn profile_operation_declines_competing_request_uuid_and_contradictory_progress() {
    run(async |sending, writer, origin, _| {
        let mut rival = profile_request();
        rival.expected_revision += 1;
        let prepared = sending
            .enqueue_profile_photo(OTHER.into(), rival)
            .await
            .unwrap();
        let adopt = |progress| {
            sending.adopt_profile_photo(Origin { ..origin }, JOB.into(), recorded(), progress)
        };
        assert!(matches!(
            adopt(Progress::Pending(5)).await,
            Err(SendError::Conflict)
        ));
        assert!(matches!(
            sending.get(JOB.into()).await,
            Err(SendError::NotFound)
        ));
        assert!(sending.get(OTHER.into()).await.unwrap() == prepared);
        assert!(sending.discard(OTHER.into()).await.unwrap());

        assert_eq!(
            adopt(Progress::Pending(5)).await.unwrap().state(),
            State::Pending
        );
        let snapshot = || {
            writer
                .profile_photo_snapshot(USER, &prepared.source, JOB)
                .unwrap()
                .unwrap()
        };
        let prior = snapshot();
        for progress in [Progress::Processing(5), Progress::Pending(6)] {
            assert!(matches!(adopt(progress).await, Err(SendError::Conflict)));
            assert!(snapshot() == prior);
        }
    })
    .await;
}

#[tokio::test]
async fn profile_operation_check_conflicts_on_equal_server_revision_or_racing_local_revision() {
    run(async |sending, writer, origin, calls| {
        let bytes = recorded();
        let selector = PhotoTarget::Profile.selector(&bytes).unwrap();
        let pending = sending
            .adopt_profile_photo(origin, JOB.into(), bytes.clone(), Progress::Pending(5))
            .await
            .unwrap();
        let before = sending.get(JOB.into()).await.unwrap();
        let get = |revision| {
            Outcome::Payload(
                p::GetProfilePhotoUpdateResponse {
                    photo_update: Some(status(2, revision)),
                    photo: None,
                }
                .encode_to_vec(),
            )
        };
        let result = exchange(calls, pending.check(), GET, &selector, get(5)).await;
        assert!(matches!(result, Err(SendError::Conflict)));
        assert!(sending.get(JOB.into()).await.unwrap() == before);

        let local = sending
            .local_profile_photo_operation(42, JOB.into(), &bytes)
            .await
            .unwrap();
        let mut check = Box::pin(local.check());
        let (call, reply) = tokio::select! {
            call = calls.recv() => call.unwrap(),
            result = &mut check => panic!("Get did not dispatch: {result:?}"),
        };
        assert_eq!(call.method, GET);
        assert!(call.payload == selector);
        // Advance only the local CAS revision while a valid newer reply is held.
        let evidence = status(1, 5).encode_to_vec();
        writer
            .settle_profile_photo_action(
                USER,
                &before,
                Some(&evidence),
                Some((before.state, &before.response, &evidence)),
                |_| unreachable!(),
                || true,
            )
            .unwrap();
        reply.send(get(6)).unwrap();
        assert!(matches!(check.await, Err(SendError::Conflict)));
        let mut expected = before;
        expected.revision += 1;
        let current = writer
            .profile_photo_snapshot(USER, &expected.source, JOB)
            .unwrap();
        assert!(current == Some((expected, Some(evidence))));
    })
    .await;
}

#[tokio::test]
async fn profile_operation_rpc_redacts_peer_text_and_never_replays_uncertain_set() {
    run(async |sending, _, _, calls| {
        let job = sending
            .enqueue_profile_photo(JOB.into(), profile_request())
            .await
            .unwrap();
        let inspect = || sending.local_profile_photo_operation(42, JOB.into(), &job.payload);
        let code = crate::ErrorCode::Aborted;
        let denial = Outcome::Error(RpcError {
            code: code as i32,
            message: "private source".into(),
        });
        let prepared = inspect().await.unwrap();
        let error = exchange(calls, prepared.retry(), SET, &job.payload, denial)
            .await
            .unwrap_err();
        assert!(matches!(&error, SendError::Rpc(e) if e.code() == code));
        let current = inspect().await.unwrap();
        assert_eq!(current.state(), State::Unconfirmed);
        assert!(matches!(current.retry().await, Err(SendError::Conflict)));
        let outcome = sending.get(JOB.into()).await.unwrap().last_outcome.unwrap();
        assert_eq!(outcome.code, code as i32);
        assert!(outcome.unknown_outcome);
        assert!(!format!("{error:?} {error}").contains("private source"));

        let mut rebased = profile_request();
        rebased.expected_revision += 1;
        assert!(matches!(
            sending.enqueue_profile_photo(JOB.into(), rebased).await,
            Err(SendError::Conflict)
        ));
        let failed = p::ProfilePhotoUpdate {
            failure: p::ProfilePhotoUpdateFailure::Precondition as i32,
            ..terminal(4, 2)
        };
        let selector = profile_request().query(false);
        let current = inspect().await.unwrap();
        let reply = lookup(failed.clone());
        let result = exchange(calls, current.check(), GET, &selector, reply).await;
        assert_eq!(result.unwrap(), State::Failed);
        let settled = sending.get(JOB.into()).await.unwrap();
        assert_eq!(settled.payload, job.payload);
        assert_eq!(settled.response, p::SetProfilePhotoRequest::receipt(failed));
        assert!(settled.last_outcome.is_none());
        assert!(matches!(
            inspect().await.unwrap().retry().await,
            Err(SendError::Conflict)
        ));
    })
    .await;
}

#[tokio::test]
async fn profile_operation_retry_original_deadline_includes_predispatch_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::open(dir.path().join("profile.sqlite").to_str().unwrap()).unwrap();
    let budget = Duration::from_secs(4);
    let (client, host, calls) = connect_with(storage, |cfg| {
        cfg.connection.max_rpc_timeout = budget;
    })
    .await;
    let sending = client.sending();
    let prepared = sending
        .enqueue_profile_photo(JOB.into(), profile_request())
        .await
        .unwrap();
    let operation = sending
        .local_profile_photo_operation(42, JOB.into(), &prepared.payload)
        .await
        .unwrap();
    assert_eq!(operation.state(), State::Prepared);

    let checkpoint = client.checkpoint_save.lock().await;
    let mut retry = Box::pin(operation.retry());
    // The initial snapshot worker owns the connection gate while waiting for the checkpoint.
    tokio::time::timeout(budget, async {
        loop {
            assert!(futures_util::poll!(&mut retry).is_pending());
            let mut probe = Box::pin(client.connect_lock.lock());
            if futures_util::poll!(&mut probe).is_pending() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry did not reach its predispatch snapshot");
    assert!(calls.is_empty());

    tokio::time::pause();
    tokio::time::advance(budget + Duration::from_millis(100)).await;
    tokio::time::resume();
    let result = tokio::time::timeout(budget / 4, retry).await;
    drop(checkpoint);

    // Drain the admitted read before checking for a late dispatch transition or Set.
    let connection = tokio::time::timeout(budget, client.connect_lock.lock())
        .await
        .expect("retry snapshot worker did not drain");
    drop(connection);
    let current = sending.get(JOB.into()).await;
    client.close().await;
    host.close().await;
    assert!(matches!(
        result,
        Ok(Err(SendError::Rpc(error))) if error.code() == crate::ErrorCode::DeadlineExceeded
    ));
    assert!(current.unwrap() == prepared);
    assert!(
        calls.is_empty(),
        "expired retry dispatched after validation"
    );
}
