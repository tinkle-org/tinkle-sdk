use super::*;
use crate::photo_replacement::PreparedPhotoReplacement;

fn upload(target: PhotoTarget) -> PreparedPhotoReplacement {
    let file = p::FileInfo {
        file_id: 9,
        size_bytes: 50,
        sha256: vec![3; 32].into(),
        mime_type: Some("image/png".into()),
        ..Default::default()
    };
    let source = p::MediaSource {
        media: Some(p::media_source::Media::Photo(p::PhotoSource {
            file_id: 9,
            metadata: profile_request().source.unwrap().metadata,
            ..Default::default()
        })),
    };
    target
        .prepare(&file.encode_to_vec(), &source.encode_to_vec(), &[3; 32])
        .unwrap()
}

#[tokio::test]
async fn profile_write_binds_new_keys_original_scope_and_exact_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.sqlite");
    let path = path.to_str().unwrap();
    let writer = Storage::open(path).unwrap();
    writer.clear_principal(USER).unwrap();
    let database = writer.authored_cache_identity().unwrap();
    let incarnation = writer.principal_cache_incarnation(USER).unwrap();
    assert!(incarnation > 0);
    let db = Storage::open_existing(path, &database).unwrap();
    let (client, host, mut calls) = connect_fixture(db, |_| {}, true).await;
    let sending = client.sending();
    let photo = upload(PhotoTarget::Profile);
    for (owner, source, revision) in [
        (43, &photo, "1"),
        (42, &photo, "0"),
        (42, &photo, "01"),
        (42, &upload(PhotoTarget::Room(7)), "1"),
    ] {
        assert!(sending
            .prepare_profile_photo_write(owner, source, revision)
            .await
            .is_err());
    }
    assert!(sending.jobs().await.unwrap().is_empty());
    let write = sending
        .prepare_profile_photo_write(42, &photo, &u64::MAX.to_string())
        .await
        .unwrap();
    let origin = write.origin().unwrap();
    assert_eq!(origin.owner, 42);
    assert_eq!(origin.trust, &support::trust());
    assert_eq!(origin.endpoint, ("127.0.0.1", client.config().primary_port));
    assert_eq!(origin.wire_epoch, env!("TINKLE_SCHEMA_WIRE_ID"));
    assert_eq!(
        (origin.database, origin.incarnation),
        (database.as_str(), incarnation)
    );
    let id = write.job_id().to_owned();
    let bytes = write.request().to_owned();
    let request = p::SetProfilePhotoRequest::decode(&*bytes).unwrap();
    assert!(uuid(&id) && uuid(&request.request_id) && id != request.request_id);
    assert_eq!(request.expected_revision, u64::MAX);
    assert_eq!(request.source, profile_request().source);
    let (job, evidence) = writer
        .profile_photo_snapshot(USER, &origin.trust.outbox_namespace(), &id)
        .unwrap()
        .unwrap();
    assert!(
        job.payload == bytes && job.state == OutgoingState::ActionPrepared && evidence.is_none()
    );
    assert!(matches!(
        sending
            .reopen_profile_photo_write(
                Origin {
                    database: "foreign",
                    ..origin
                },
                id.clone(),
                &bytes
            )
            .await,
        Err(SendError::ScopeChanged)
    ));
    let reopen = || sending.reopen_profile_photo_write(Origin { ..origin }, id.clone(), &bytes);
    assert!(matches!(
        sending.prepare_profile_photo_write(42, &photo, "1").await,
        Err(SendError::Conflict)
    ));
    assert_eq!(sending.jobs().await.unwrap().len(), 1);
    let mut rival = job.clone();
    rival.job_id = OTHER.into();
    writer.insert_outgoing(USER, &rival).unwrap();
    assert!(matches!(reopen().await, Err(SendError::Conflict)));
    assert!(writer.discard_outgoing(USER, &job.source, OTHER).unwrap());
    let first = reopen().await.unwrap();
    assert_eq!(first.state(), State::Prepared);
    assert!(calls.is_empty());
    let reply = p::SetProfilePhotoRequest::receipt(p::ProfilePhotoUpdate {
        request_id: request.request_id,
        ..status(1, 1)
    });
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        exchange(
            &mut calls,
            first.retry(),
            SET,
            &bytes,
            Outcome::Payload(reply),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap(), State::Pending);
    assert_eq!(reopen().await.unwrap().state(), State::Pending);
    assert!(matches!(
        write.into_operation().retry().await,
        Err(SendError::Conflict)
    ));
    writer.clear_principal(USER).unwrap();
    assert!(matches!(
        sending.prepare_profile_photo_write(42, &photo, "1").await,
        Err(SendError::ScopeChanged)
    ));
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn acknowledged_profile_releases_the_slot_but_not_the_original_selector() {
    let dir = tempfile::tempdir().unwrap();
    let db = Storage::open(dir.path().join("profile.sqlite").to_str().unwrap()).unwrap();
    let (client, host, mut calls) = connect_fixture(db, |_| {}, true).await;
    let sending = client.sending();
    let write = sending
        .prepare_profile_photo_write(42, &upload(PhotoTarget::Profile), "7")
        .await
        .unwrap();
    let original = p::SetProfilePhotoRequest::decode(write.request()).unwrap();
    let restore = || {
        sending.reopen_profile_photo_write(
            write.origin().unwrap(),
            write.job_id().into(),
            write.request(),
        )
    };
    let pending = restore().await.unwrap();
    assert!(restore().await.unwrap().dismiss().await.is_err());
    let status = p::ProfilePhotoUpdate {
        request_id: original.request_id.clone(),
        gallery_revision: 8,
        reference_withheld: Some(true),
        ..terminal(3, 1)
    };
    let result = exchange(
        &mut calls,
        pending.retry(),
        SET,
        write.request(),
        Outcome::Payload(p::SetProfilePhotoRequest::receipt(status)),
    )
    .await
    .unwrap();
    assert_eq!(result, State::Accepted);
    let displayed = restore().await.unwrap();
    let stale = restore().await.unwrap();
    assert!(displayed.revision() > 0);
    displayed.dismiss().await.unwrap();
    assert!(stale.dismiss().await.is_err());
    assert!(restore().await.is_err());
    assert!(sending
        .enqueue_profile_photo(OTHER.into(), original)
        .await
        .is_err());
    assert!(sending.jobs().await.unwrap().is_empty());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn profile_write_requires_both_installed_enrollment_and_durable_storage() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Storage::open(dir.path().join("profile.sqlite").to_str().unwrap()).unwrap();
    for (db, bound) in [(disk, false), (Storage::open_in_memory().unwrap(), true)] {
        let (client, host, calls) = connect_fixture(db, |_| {}, bound).await;
        let result = client
            .sending()
            .prepare_profile_photo_write(42, &upload(PhotoTarget::Profile), "1")
            .await;
        assert!(matches!(
            (bound, result),
            (false, Err(SendError::ScopeChanged)) | (true, Err(SendError::NoStorage))
        ));
        assert!(client.sending().jobs().await.unwrap().is_empty() && calls.is_empty());
        client.close().await;
        host.close().await;
    }
}
