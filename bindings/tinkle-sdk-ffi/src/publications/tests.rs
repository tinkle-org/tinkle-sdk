use super::*;
use std::time::Duration;
use tokio::{sync::oneshot, time::timeout};

const LIMIT: Duration = Duration::from_secs(2);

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
