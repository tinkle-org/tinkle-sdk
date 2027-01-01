use super::*;
mod connected;
use std::time::Duration;
use tokio::{sync::oneshot, time::timeout};

const LIMIT: Duration = Duration::from_secs(2);

#[test]
fn typed_audience_preserves_explicit_mode_and_selected_order() {
    use PublicationAudience::*;
    let ids = vec![i64::MAX, 7, 9];
    for (input, mode, user_ids) in [
        (Contacts, 1, vec![]),
        (
            Selected {
                user_ids: ids.clone(),
            },
            2,
            ids,
        ),
        (Everyone, 3, vec![]),
    ] {
        assert_eq!(
            p::SocialAudience::from(input),
            p::SocialAudience { mode, user_ids }
        );
    }
}

#[tokio::test]
async fn typed_publications_reject_malformed_input_and_require_returning() {
    use PublicationAudience::{Contacts, Selected};
    use PublicationKind::{Daily, Post};
    let client = crate::client::disconnected_test_client();
    let photo = |file_id| PreparedVisualMedia::Photo {
        file_id,
        thumbnail: None,
    };
    for (kind, items) in [
        (Daily, vec![]),
        (Daily, vec![photo(1); 2]),
        (Post, vec![photo(1); 11]),
        (Post, vec![photo(1), photo(-1)]),
    ] {
        assert!(matches!(
            client.stage_prepared_publication(42, kind, items).await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
    let submit = |kind, caption, audience, also_post| {
        client.submit_prepared_publication(42, kind, vec![photo(1)], caption, audience, also_post)
    };
    for user_ids in [
        vec![],
        vec![42],
        vec![0],
        vec![7, 7],
        vec![i64::MAX; UNARY_REQUEST_LIMIT],
    ] {
        assert!(matches!(
            submit(Daily, None, Selected { user_ids }, true).await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
    assert!(matches!(
        submit(Post, None, Contacts, true).await,
        Err(FfiSendError::InvalidRequest)
    ));
    assert!(matches!(
        submit(Post, Some("é".repeat(32768)), Contacts, false).await,
        Err(FfiSendError::InvalidRequest)
    ));
    for kind in [Daily, Post] {
        assert!(matches!(
            client
                .stage_prepared_publication(42, kind, vec![photo(1)])
                .await,
            Err(FfiSendError::Rpc {
                error: FfiError::NotConnected
            })
        ));
    }
    for kind in [Daily, Post] {
        assert!(matches!(
            submit(kind, None, Contacts, false).await,
            Err(FfiSendError::Rpc {
                error: FfiError::NotConnected
            })
        ));
    }
}

fn armed() -> (PublicationInvalidationWatch, oneshot::Sender<()>) {
    let (tx, rx) = oneshot::channel();
    let watch = PublicationInvalidationWatch::new(async move {
        let _ = rx.await;
    });
    (watch, tx)
}

#[test]
fn arm_checks_admission_synchronously() {
    let client = crate::client::disconnected_test_client();
    for kind in [PublicationKind::Daily, PublicationKind::Post] {
        assert!(matches!(
            client.watch_publication_invalidation(42, kind, i64::MAX),
            Err(FfiError::Sync(_))
        ));
    }
}

#[tokio::test]
async fn stage_and_import_reject_oversized_descriptor_batches() {
    let client = crate::client::disconnected_test_client();
    let photo = p::PhotoSource {
        file_id: 1,
        inline_preview: Some(p::InlinePreview {
            jpeg: vec![0; UNARY_REQUEST_LIMIT / 2].into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let items = |source: Vec<u8>| {
        assert!(source.len() <= UNARY_REQUEST_LIMIT);
        ["a", "b"]
            .into_iter()
            .map(|handle| PublicationInput {
                handle: handle.into(),
                source: source.clone(),
            })
            .collect()
    };
    let prepared = p::MediaSource {
        media: Some(p::media_source::Media::Photo(photo.clone())),
    };
    let legacy = p::SocialMediaSource {
        media: Some(p::social_media_source::Media::Photo(photo)),
    };
    for action in [
        PublicationAction::Stage {
            items: items(prepared.encode_to_vec()),
        },
        PublicationAction::ImportLegacy {
            items: items(legacy.encode_to_vec()),
            original: None,
        },
    ] {
        assert!(matches!(
            client
                .publication_command(42, PublicationKind::Post, action)
                .await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
}

#[tokio::test]
async fn stage_and_import_reject_ambiguous_or_unknown_sources_before_admission() {
    let client = crate::client::disconnected_test_client();
    let photo = [10, 2, 8, 7];
    for (legacy, video) in [(false, 50), (true, 18)] {
        for source in [
            vec![],
            photo.repeat(2),
            [photo, [video, 2, 8, 9]].concat(),
            [[video, 2, 8, 9], photo].concat(),
            [photo.as_slice(), &[82, 0]].concat(),
            vec![10, 4, 8, 0, 8, 7],         // overwritten file ID
            vec![video, 4, 8, 9, 40, 1],     // unknown source field
            vec![10, 6, 8, 7, 26, 2, 32, 1], // unknown preview field
            vec![10, 3, 8, 7],
        ] {
            let items = vec![PublicationInput {
                handle: "private".into(),
                source,
            }];
            let action = if legacy {
                PublicationAction::ImportLegacy {
                    items,
                    original: None,
                }
            } else {
                PublicationAction::Stage { items }
            };
            assert!(matches!(
                client
                    .publication_command(42, PublicationKind::Daily, action)
                    .await,
                Err(FfiSendError::InvalidRequest)
            ));
        }
    }
}

#[tokio::test]
async fn submit_rejects_ambiguous_or_unknown_audience_before_admission() {
    let client = crate::client::disconnected_test_client();
    for audience in [
        vec![],
        vec![8, 1, 8, 3],
        vec![8, 2, 16, 7, 8, 2],
        vec![8, 3, 24, 1],
        vec![8, 4],
        vec![8, 0x83, 0x80, 0x80, 0x80, 0x10], // 2^32 + 3 must not become Everyone
        vec![8, 2, 18, 1, 0x80],
        vec![0; UNARY_REQUEST_LIMIT + 1],
    ] {
        let action = PublicationAction::Submit {
            order: vec!["private".into()],
            caption: Some("private".into()),
            audience,
            also_post: false,
        };
        assert!(matches!(
            client
                .publication_command(42, PublicationKind::Post, action)
                .await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
}

#[test]
fn publication_inputs_preserve_video_selectors_and_mixed_audience_id_order() {
    assert!(matches!(
        decode_source::<p::MediaSource>(&[50, 2, 8, 9], 6).unwrap().media,
        Some(p::media_source::Media::Video(v)) if v.file_id == 9
    ));
    assert!(matches!(
        decode_source::<p::SocialMediaSource>(&[18, 2, 8, 9], 2).unwrap().media,
        Some(p::social_media_source::Media::Video(v)) if v.file_id == 9
    ));
    let audience = decode_audience(&[16, 9, 8, 2, 18, 2, 7, 5, 16, 8]).unwrap();
    assert_eq!(audience.mode, 2);
    assert_eq!(audience.user_ids, [9, 7, 5, 8]);
}

#[tokio::test]
async fn signal_before_first_wait_is_terminal() {
    let (watch, tx) = armed();
    tx.send(()).unwrap();
    timeout(LIMIT, watch.wait()).await.unwrap().unwrap();
    timeout(LIMIT, watch.wait()).await.unwrap().unwrap();
    watch.stop();
}

#[tokio::test]
async fn stop_or_drop_before_wait_releases_only_this_registration() {
    let (watch, tx) = armed();
    let (other, other_tx) = armed();
    watch.stop();
    watch.stop();
    assert!(tx.is_closed());
    timeout(LIMIT, watch.wait()).await.unwrap().unwrap();
    assert!(!other_tx.is_closed());
    drop(other);
    assert!(other_tx.is_closed());
}

#[tokio::test]
async fn stop_releases_signal_before_waking_the_single_waiter() {
    let (started, pending) = oneshot::channel();
    let (tx, rx) = oneshot::channel::<()>();
    let watch = Arc::new(PublicationInvalidationWatch::new(async move {
        started.send(()).unwrap();
        let _ = rx.await;
    }));
    let waiter = watch.clone();
    let wait = tokio::spawn(async move { waiter.wait().await });
    timeout(LIMIT, pending).await.unwrap().unwrap();
    assert!(matches!(
        timeout(LIMIT, watch.wait()).await.unwrap(),
        Err(FfiError::Sync(_))
    ));
    assert!(!tx.is_closed());
    watch.stop();
    assert!(tx.is_closed());
    watch.stop();
    timeout(LIMIT, wait).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn cancelling_a_pending_wait_detaches_even_with_a_retained_handle() {
    let (watch, tx) = armed();
    tokio::select! { biased;
        _ = watch.wait() => panic!("wait completed without invalidation"),
        _ = std::future::ready(()) => {}
    }
    assert!(tx.is_closed());
    timeout(LIMIT, watch.wait()).await.unwrap().unwrap();
}
