use super::*;
use PreparedVisualMedia::{Photo, Video};

#[cfg(tinkle_async_actions)]
mod connected;

const PHOTO: PreparedVisualMedia = Photo {
    file_id: i64::MAX,
    thumbnail: None,
};

#[test]
fn album_preserves_targets_order_and_completed_thumbnail() {
    use p::{media_source::Media, target::Kind};
    for (target, kind) in [
        (
            AlbumTarget::User { user_id: i64::MAX },
            Kind::UserId(i64::MAX),
        ),
        (AlbumTarget::Room { chat_id: 9 }, Kind::ChatId(9)),
    ] {
        assert_eq!(p::Target::try_from(target).unwrap().kind, Some(kind));
    }
    let video = Video {
        file_id: 8,
        thumbnail: Some(FfiThumbnailSource {
            file_id: 7,
            width: 320,
            height: 1,
        }),
    };
    let sources = prepared_sources(vec![PHOTO, video, PHOTO], 2..=10).unwrap();
    assert_eq!(sources[0], sources[2]);
    assert_eq!(
        sources[0].media,
        Some(Media::Photo(p::PhotoSource {
            file_id: i64::MAX,
            ..Default::default()
        }))
    );
    assert_eq!(
        sources[1].media,
        Some(Media::Video(p::VideoSource {
            file_id: 8,
            thumbnail: Some(p::ThumbnailSource {
                file_id: 7,
                width: 320,
                height: 1,
            }),
            ..Default::default()
        }))
    );
}

#[tokio::test]
async fn album_rejects_invalid_items_before_scope_and_never_falls_back_to_single() {
    let client = crate::client::disconnected_test_client();
    let send = |items| client.send_album(42, AlbumTarget::User { user_id: 5 }, items);
    for count in [0, 1, 11] {
        assert!(matches!(
            send(vec![PHOTO; count]).await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
    for (main, file_id, width, height) in [
        (0, 1, 2, 3),
        (1, -1, 2, 3),
        (1, 1, 2, 3),
        (1, 2, 0, 3),
        (1, 2, 3, 321),
    ] {
        let video = Video {
            file_id: main,
            thumbnail: Some(FfiThumbnailSource {
                file_id,
                width,
                height,
            }),
        };
        assert!(matches!(
            send(vec![PHOTO, video]).await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
    for target in [
        AlbumTarget::User { user_id: -1 },
        AlbumTarget::Room { chat_id: 0 },
    ] {
        assert!(matches!(
            client.send_album(42, target, vec![PHOTO; 2]).await,
            Err(FfiSendError::InvalidRequest)
        ));
    }
    for count in [2, 10] {
        assert!(matches!(
            send(vec![PHOTO; count]).await,
            Err(FfiSendError::NoPrincipal)
        ));
    }
}
