use super::*;
use crate::actions::tests::visual::peer::{bounded, failure, Peer};
use syntra_core::{proto::rpc_result::Outcome, ErrorCode};
use tinkle_sdk_schema::methods::socialservice as rpc;
use PreparedVisualMedia::{Photo, Video};
use PublicationKind::{Daily, Post};

struct Database(std::path::PathBuf);

impl Database {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "publication-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    async fn open(&self) -> (Arc<TinkleClient>, Peer) {
        Peer::with_storage(
            crate::sqlite::SqliteStorage::open_async(
                self.0.join("db").to_str().unwrap().to_owned(),
            )
            .await
            .unwrap(),
        )
        .await
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const PHOTO: PreparedVisualMedia = Photo {
    file_id: 9,
    thumbnail: None,
};
const VIDEO: PreparedVisualMedia = Video {
    file_id: 11,
    thumbnail: None,
};

async fn initial(post: bool, dual: bool, count: usize) {
    let db = Database::new();
    let (client, mut peer) = db.open().await;
    let kind = || if post { Post } else { Daily };
    let mut items = vec![PHOTO; count];
    if count > 1 {
        items[0] = VIDEO;
    }
    client
        .stage_prepared_publication(42, kind(), items.clone())
        .await
        .unwrap();
    let read = || client.local_publication_draft(42, kind());
    let before = read().await.unwrap();
    assert!(!before.pending && before.receipt.is_none());
    assert_eq!(before.items.len(), count);
    assert!(matches!(
        client
            .retry_publication_draft(42, kind(), before.basis.clone())
            .await,
        Err(FfiSendError::NotFound)
    ));
    items.reverse();
    let users = vec![i64::MAX, 7, 3];
    let caption = if post {
        Some(" ordered ".to_owned())
    } else {
        dual.then(String::new)
    };
    let mut attempt = Box::pin(client.submit_prepared_publication(
        42,
        kind(),
        items.clone(),
        caption.clone(),
        PublicationAudience::Selected {
            user_ids: users.clone(),
        },
        dual,
    ));
    let (call, reply) = peer.hold(&mut attempt).await;
    let (key, media, text, audience, response) = if post {
        assert_eq!(call.method, rpc::PUBLISH_POST);
        let r = p::PublishPostRequest::decode(call.payload.as_slice()).unwrap();
        (
            r.request_id,
            r.media,
            r.caption,
            r.audience,
            p::PublishPostResponse {
                post_id: 21,
                updates: vec![],
            }
            .encode_to_vec(),
        )
    } else {
        assert_eq!(call.method, rpc::PUBLISH_DAILY);
        let r = p::PublishDailyRequest::decode(call.payload.as_slice()).unwrap();
        assert_eq!(r.also_publish_post, dual);
        assert!(r.post_audience.is_none());
        (
            r.request_id,
            vec![r.media.unwrap()],
            r.caption,
            r.audience,
            p::PublishDailyResponse {
                daily_id: 20,
                post_id: dual.then_some(21),
                updates: vec![],
            }
            .encode_to_vec(),
        )
    };
    assert!(tinkle_sdk_schema::sync::session_id(&key));
    assert_eq!(text.map(|v| v.text), caption);
    assert_eq!(
        audience,
        Some(p::SocialAudience {
            mode: 2,
            user_ids: users
        })
    );
    assert_eq!(media.len(), count);
    for (source, item) in media.iter().zip(items) {
        assert_eq!(
            Item::prepared("test".into(), item.try_into().unwrap())
                .unwrap()
                .source
                .as_ref(),
            Some(source)
        );
    }
    assert!(read().await.unwrap().pending);
    reply.send(Outcome::Payload(response)).unwrap();
    let receipt = attempt.await.unwrap();
    assert_eq!(receipt.request_id, key);
    assert_eq!(receipt.daily_id, (!post).then_some(20));
    assert_eq!(receipt.post_id, (dual || post).then_some(21));
    let after = read().await.unwrap();
    assert!(!after.pending && after.items.is_empty());
    let ids = after.receipt.unwrap();
    assert_eq!(
        (ids.daily_id, ids.post_id),
        (receipt.daily_id, receipt.post_id)
    );
    peer.close(&client).await;
}

#[tokio::test]
async fn first_prepared_daily_dual_and_ordered_posts_commit_exact_ids() {
    for (post, dual, count) in [
        (false, false, 1),
        (false, true, 1),
        (true, false, 1),
        (true, false, 10),
    ] {
        bounded(initial(post, dual, count)).await;
    }
}

#[tokio::test]
async fn displayed_draft_retries_only_the_frozen_request() {
    bounded(async {
        let db = Database::new();
        let (client, mut peer) = db.open().await;
        client
            .stage_prepared_publication(42, Post, vec![PHOTO, VIDEO, PHOTO])
            .await
            .unwrap();
        let read = || client.local_publication_draft(42, Post);
        let draft = read().await.unwrap();
        let input = || PublicationSubmission {
            order: draft.items.iter().rev().map(|i| i.handle.clone()).collect(),
            caption: None,
            audience: PublicationAudience::Contacts,
            also_post: false,
        };
        let first = || client.submit_publication_draft(42, Post, draft.basis.clone(), input());
        drop(first());
        assert_eq!(read().await.unwrap().basis, draft.basis);
        let mut attempt = Box::pin(first());
        let (original, answer) = peer.hold(&mut attempt).await;
        assert_eq!(original.method, rpc::PUBLISH_POST);
        drop(attempt);
        let _ = answer.send(failure(ErrorCode::Unavailable));
        let frozen = read().await.unwrap();
        assert!(frozen.pending);
        assert!(matches!(first().await, Err(FfiSendError::Conflict)));
        peer.close(&client).await;
        drop(client);
        let (client, mut peer) = db.open().await;
        let read = || client.local_publication_draft(42, Post);
        assert_eq!(read().await.unwrap().basis, frozen.basis);
        let retry = |basis| client.retry_publication_draft(42, Post, basis);
        assert!(matches!(
            retry(draft.basis.clone()).await,
            Err(FfiSendError::Conflict)
        ));
        for iteration in 0..4 {
            let mut next = Box::pin(retry(read().await.unwrap().basis));
            let (call, reply) = peer.hold(&mut next).await;
            assert_eq!(call.method, original.method);
            assert_eq!(call.payload, original.payload);
            match iteration {
                0 => {
                    reply.send(Outcome::Payload(vec![8, 21, 8, 21])).unwrap();
                    assert!(matches!(next.await, Err(FfiSendError::InvalidRequest)));
                }
                1 => {
                    // A dual Daily receipt is not a Post receipt plus an ignorable sibling.
                    reply.send(Outcome::Payload(vec![8, 21, 16, 22])).unwrap();
                    assert!(matches!(next.await, Err(FfiSendError::InvalidRequest)));
                }
                2 => {
                    reply.send(failure(ErrorCode::Unavailable)).unwrap();
                    assert!(next.await.is_err());
                }
                _ => {
                    reply.send(Outcome::Payload(vec![8, 21])).unwrap();
                    assert_eq!(next.await.unwrap().post_id, Some(21));
                }
            }
        }
        assert!(matches!(
            retry(frozen.basis).await,
            Err(FfiSendError::Conflict)
        ));
        peer.close(&client).await;
    })
    .await;
}
