use super::*;
use crate::publications::Kind;
use tinkle_sdk_schema::methods::socialservice as s;

const KEY: &str = "fedcba98-7654-4321-8123-456789012345";

fn edits() -> [(&'static str, Vec<u8>); 7] {
    [
        (
            s::EDIT_DAILY,
            p::EditDailyRequest {
                request_id: KEY.into(),
                daily_id: 7,
                caption: Some(Default::default()),
                audience: None,
            }
            .encode_to_vec(),
        ),
        (
            s::EDIT_POST,
            p::EditPostRequest {
                request_id: KEY.into(),
                post_id: 7,
                caption: None,
                audience: daily(false).audience,
            }
            .encode_to_vec(),
        ),
        (
            s::DELETE_DAILY,
            p::DeleteDailyRequest {
                request_id: KEY.into(),
                daily_id: 7,
            }
            .encode_to_vec(),
        ),
        (
            s::DELETE_POST,
            p::DeletePostRequest {
                request_id: KEY.into(),
                post_id: 7,
            }
            .encode_to_vec(),
        ),
        (
            s::MARK_DAILY_SEEN,
            p::MarkDailySeenRequest {
                request_id: KEY.into(),
                daily_id: 7,
            }
            .encode_to_vec(),
        ),
        (
            s::SET_POST_LIKE,
            p::SetPostLikeRequest {
                request_id: KEY.into(),
                post_id: 7,
                liked: Some(false),
            }
            .encode_to_vec(),
        ),
        (
            s::SAVE_DAILY_AS_POST,
            p::SaveDailyAsPostRequest {
                request_id: KEY.into(),
                daily_id: 7,
                post_audience: daily(false).audience,
            }
            .encode_to_vec(),
        ),
    ]
}

#[tokio::test]
async fn denied_session_cannot_leave_a_fresh_social_intent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("community");
    let db = Arc::new(crate::Storage::open(path.to_str().unwrap()).unwrap());
    let (client, host, calls) = connected(Some(db)).await;
    let generation = client.session_generation().unwrap();
    client.session_state.denial(generation);
    assert!(client.mark_viewed_daily(42, 7).await.is_err());
    let sql = rusqlite::Connection::open(path).unwrap();
    let n: i64 = sql
        .query_row("SELECT COUNT(*) FROM community_intent_v1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn social_edits_bind_kind_and_never_disclose_unrelated_bodies() {
    use futures_util::poll;
    let (client, host, mut calls) = connected(None).await;
    for (method, payload) in edits() {
        let mut daily = Box::pin(
            client
                .watch_publication_invalidation(42, Kind::Daily, 7)
                .unwrap(),
        );
        let mut post = Box::pin(
            client
                .watch_publication_invalidation(42, Kind::Post, 7)
                .unwrap(),
        );
        let save = method == s::SAVE_DAILY_AS_POST;
        let tag = if save { 2 } else { 1 };
        let receipt = if save { vec![8, 17] } else { vec![] };
        let reply = wire::joined([
            receipt.clone(),
            sibling(
                tag,
                Change::PostLikesChanged(p::PostLikesChanged { post_id: 7 }),
            ),
            sibling(
                tag,
                Change::DailySeenChanged(p::DailySeenChanged { daily_id: 7 }),
            ),
            addition(tag),
        ]);
        let raw = || client.call_raw(method, payload.clone(), 3000);
        assert_eq!(
            exchange(&mut calls, method, &payload, reply, raw())
                .await
                .unwrap(),
            receipt
        );
        assert_eq!(
            poll!(&mut daily).is_ready(),
            matches!(method, s::EDIT_DAILY | s::DELETE_DAILY)
        );
        assert_eq!(
            poll!(&mut post).is_ready(),
            matches!(method, s::EDIT_POST | s::DELETE_POST)
        );
        let bad = if save { vec![8, 17, 8, 18] } else { vec![8, 1] };
        assert!(matches!(
            exchange(&mut calls, method, &payload, bad, raw()).await,
            Err(TinkleError::Codec(_))
        ));
        let duplicate = wire::joined([payload, vec![16, 9]]);
        assert!(matches!(
            client.call_raw(method, duplicate, 100).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    for (method, payload) in [
        (
            s::SET_POST_LIKE,
            p::SetPostLikeRequest {
                request_id: KEY.into(),
                post_id: 7,
                liked: None,
            }
            .encode_to_vec(),
        ),
        (
            s::EDIT_DAILY,
            p::EditDailyRequest {
                request_id: KEY.into(),
                daily_id: 7,
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            s::EDIT_POST,
            p::EditPostRequest {
                request_id: KEY.into(),
                post_id: 7,
                audience: Some(p::SocialAudience {
                    mode: 2,
                    user_ids: vec![42],
                }),
                caption: None,
            }
            .encode_to_vec(),
        ),
    ] {
        assert!(matches!(
            client.call_raw(method, payload, 100).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

fn media(file_id: i64) -> p::SocialMediaSource {
    p::SocialMediaSource {
        media: Some(p::social_media_source::Media::Photo(p::PhotoSource {
            file_id,
            ..Default::default()
        })),
    }
}

fn daily(dual: bool) -> p::PublishDailyRequest {
    p::PublishDailyRequest {
        request_id: KEY.into(),
        audience: Some(p::SocialAudience {
            mode: 2,
            user_ids: vec![9, 7],
        }),
        media: Some(media(17)),
        also_publish_post: dual,
        post_audience: dual.then(|| p::SocialAudience {
            mode: 1,
            user_ids: vec![],
        }),
        caption: None,
    }
}

fn post() -> p::PublishPostRequest {
    p::PublishPostRequest {
        request_id: KEY.into(),
        audience: daily(false).audience,
        media: vec![media(23), media(17), media(23)],
        caption: Some(p::SocialCaption {
            text: " é ".into(),
            entities: vec![],
        }),
    }
}

#[tokio::test]
async fn direct_publications_require_every_identity_and_keep_original_media_order() {
    let (client, host, mut calls) = connected(None).await;
    let social = client.social();
    let daily_wire = daily(true).encode_to_vec();
    let post_wire = post().encode_to_vec();
    let removal = |tag| {
        sibling(
            tag,
            Change::DailyRemoved(p::DailyRemoved {
                daily_id: 7,
                revision: 2,
            }),
        )
    };
    let watch = || {
        client
            .watch_publication_invalidation(42, Kind::Daily, 7)
            .unwrap()
    };
    let daily_viewer = watch();
    let ok = vec![8, 7, 16, 9];
    let returned = exchange(
        &mut calls,
        s::PUBLISH_DAILY,
        &daily_wire,
        wire::joined([removal(3), wire::message(3, [255]), ok.clone(), removal(3)]),
        async { Ok(social.publish_daily(daily(true)).await?.encode_to_vec()) },
    )
    .await
    .unwrap();
    assert_eq!(returned, ok);
    tokio::time::timeout(WAIT, daily_viewer).await.unwrap();
    let returned = exchange(&mut calls, s::PUBLISH_POST, &post_wire, vec![8, 9], async {
        Ok(social.publish_post(post()).await?.encode_to_vec())
    })
    .await
    .unwrap();
    assert_eq!(returned, [8, 9]);
    for (method, tag, request, incomplete) in [
        (s::PUBLISH_DAILY, 3, daily_wire, vec![8, 7]),
        (
            s::PUBLISH_DAILY,
            3,
            daily(false).encode_to_vec(),
            vec![8, 7, 16, 9],
        ),
        (s::PUBLISH_POST, 2, post_wire, vec![8, 0]),
    ] {
        for bad in [incomplete, vec![8, 7, 8, 9], vec![]] {
            let viewer = watch();
            let result = exchange(
                &mut calls,
                method,
                &request,
                wire::joined([bad, removal(tag)]),
                client.call_raw(method, request.clone(), 3000),
            )
            .await;
            assert!(matches!(result, Err(TinkleError::Codec(_))));
            tokio::time::timeout(WAIT, viewer).await.unwrap();
        }
    }
    // Explicit false before the UUID must not be silently re-encoded.
    let original = wire::joined([vec![40, 0], daily(false).encode_to_vec()]);
    let result = exchange(
        &mut calls,
        s::PUBLISH_DAILY,
        &original,
        vec![8, 7],
        client.call_raw(s::PUBLISH_DAILY, original.clone(), 3000),
    )
    .await
    .unwrap();
    assert_eq!(result, [8, 7]);
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn invalid_publication_never_dispatches_or_acquires_a_different_selector() {
    let (client, host, calls) = connected(None).await;
    let invalid = p::SocialAudience {
        mode: 2,
        user_ids: vec![42],
    };
    for (method, wire) in [
        (
            s::PUBLISH_DAILY,
            p::PublishDailyRequest {
                also_publish_post: false,
                ..daily(true)
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_DAILY,
            p::PublishDailyRequest {
                post_audience: Some(invalid.clone()),
                ..daily(true)
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_DAILY,
            p::PublishDailyRequest {
                request_id: KEY.to_uppercase(),
                ..daily(false)
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_POST,
            p::PublishPostRequest {
                audience: Some(invalid),
                ..post()
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_POST,
            p::PublishPostRequest {
                media: vec![media(7), media(0)],
                ..post()
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_POST,
            p::PublishPostRequest {
                media: vec![media(7); 11],
                ..post()
            }
            .encode_to_vec(),
        ),
        (
            s::PUBLISH_POST,
            wire::joined([post().encode_to_vec(), wire::message(1, KEY.as_bytes())]),
        ),
    ] {
        assert!(matches!(
            client.call_raw(method, wire, 250).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn direct_publish_loss_and_cancellation_do_not_replay() {
    for (method, request) in edits().into_iter().chain([
        (s::PUBLISH_DAILY, daily(true).encode_to_vec()),
        (s::PUBLISH_POST, post().encode_to_vec()),
    ]) {
        let (client, host, mut calls) = connected(None).await;
        let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
        let (sent, _held) = tokio::select! {
            e = &mut work => panic!("missing {method}: {e:?}"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        assert_eq!(sent.payload, request);
        host.suspend();
        let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
        assert!(error.is_unknown_outcome());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
        tokio::time::timeout(WAIT, sticker_command_tests::interrupted(method, request))
            .await
            .unwrap();
    }
}
