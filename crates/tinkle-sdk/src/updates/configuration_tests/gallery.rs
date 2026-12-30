//! The account worker owns gallery membership independently of avatar output.
use super::*;

fn gallery(revision: u64, selected: i64, other: i64) -> p::GetProfilePhotosResponse {
    let photo = |id, clock| p::ProfilePhoto {
        user_id: 42,
        photo_id: id,
        file_id: id + 40,
        metadata: Some(p::ImageMetadata {
            width: 32,
            height: 32,
            format: 1,
            validation: Some(p::MediaValidation {
                profile: 1,
                version: 1,
            }),
            ..Default::default()
        }),
        representation_revision: Some(clock),
        ..Default::default()
    };
    p::GetProfilePhotosResponse {
        photos: vec![photo(12, 2), photo(other, 4)],
        gallery_revision: Some(revision),
        selected_photo_id: Some(selected),
    }
}

async fn check(f: &Fixture, revision: u64, other: i64) {
    let row = f
        .client
        .account()
        .local_owner_photo_gallery(42)
        .await
        .unwrap()
        .unwrap();
    assert!(row.fresh);
    assert_eq!((row.value.revision, row.value.selected), (revision, 12));
    assert_eq!(row.value.ids, [12, other]);
    assert_eq!(
        f.client
            .sqlite_storage()
            .unwrap()
            .file_refcount("user:42", "", other + 40)
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn protected_gallery_withdraws_nonselected_output_and_resumes_after_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gallery");
    let path = path.to_str().unwrap();
    let mut f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((true, None)),
        Plan {
            gallery: Some(gallery(7, 12, 10)),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    check(&f, 7, 10).await;
    let revisions = f.client.subscribe_account_revisions(42).await.unwrap();
    let before = revisions.next().await.unwrap().unwrap().preferences;
    let hint = |id, clock| {
        Change::ProfilePhotoRepresentationChanged(p::ProfilePhotoRepresentationChanged {
            user_id: 42,
            photo_id: id,
            main_file_id: id + 40,
            representation_revision: clock,
        })
    };
    f.plan.lock().unwrap().hold_account = Some(a::GET_PROFILE_PHOTOS);
    f.send(
        batch(vec![hint(10, 4), hint(10, 1), hint(12, 2), hint(13, 6)]),
        false,
        false,
    )
    .await;
    let mut held = Vec::new();
    for _ in 0..2 {
        let (r, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(r.method, a::GET_PROFILE_PHOTOS);
        assert!(r.payload.is_empty());
        held.push(reply);
    }
    assert!(f
        .client
        .account()
        .local_owner_photo_gallery(42)
        .await
        .unwrap()
        .is_none());
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    let withdrawn = timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .preferences;
    assert!(withdrawn > before);
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        plan.gallery = Some(gallery(8, 12, 10));
    }
    for reply in held {
        reply.send(gallery(8, 12, 10).encode_to_vec()).unwrap();
    }
    f.wait(b"next", 0, Status::CaughtUp).await;
    let after = timeout(WAIT, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .preferences;
    assert!(after > withdrawn);
    check(&f, 8, 10).await;
    revisions.stop();
    f.plan.lock().unwrap().hold_account = Some(a::GET_PROFILE_PHOTOS);
    f.send(
        ResultPage::ResetRequired(p::UpdateResetRequired {
            baseline: Some(state(b"reset")),
        }),
        false,
        false,
    )
    .await;
    let (r, late) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(r.method, a::GET_PROFILE_PHOTOS);
    assert_eq!(f.progress(), (b"reset".to_vec(), 1, true));
    assert!(f
        .client
        .account()
        .local_owner_photo_gallery(42)
        .await
        .unwrap()
        .is_none());
    f.stop().await;
    let f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((false, None)),
        Plan {
            gallery: Some(gallery(9, 12, 11)),
            ..Default::default()
        },
    )
    .await;
    let _ = late.send(gallery(8, 12, 10).encode_to_vec());
    f.wait(b"reset", 0, Status::CaughtUp).await;
    check(&f, 9, 11).await;
    {
        let plan = f.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.reads.iter().any(|m| m == a::GET_PROFILE_PHOTOS));
        assert!(!plan
            .reads
            .iter()
            .any(|m| m.contains("FilesService") || m.contains("SetProfilePhoto")));
    }
    f.stop().await;
}
