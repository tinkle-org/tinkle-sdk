use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use syntra_core::proto::{rpc_result::Outcome, RpcError};

#[path = "publications_tests/recovery.rs"]
mod recovery;

async fn start(db: &Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: "user:42".into(),
        incarnation: db.principal_cache_incarnation("user:42").unwrap(),
        id: 42,
    };
    pass.begin(db).unwrap();
    if reader.position(&pass).await.unwrap().checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn time(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}

fn photo() -> p::SocialMedia {
    p::SocialMedia {
        file_id: 999,
        kind: Some(p::social_media::Kind::Photo(p::ImageMetadata {
            width: 12,
            height: 8,
            format: 1,
            validation: Some(p::MediaValidation {
                profile: 2,
                version: 1,
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn daily(t: i64, revision: u64) -> p::Update {
    update(Change::DailyChanged(p::DailyChanged {
        daily: Some(p::Daily {
            daily_id: 7,
            author_id: 8,
            revision,
            media: Some(photo()),
            published_at: time(t),
            expires_at: time(t + 86400),
            ..Default::default()
        }),
    }))
}

fn viewed(revision: u64) -> p::Post {
    p::Post {
        post_id: 7,
        author_id: 8,
        media: vec![photo()],
        revision,
        published_at: time(1700000000),
        liked_by_me: true,
        like_count: revision,
        ..Default::default()
    }
}

fn changed(revision: u64) -> p::Update {
    update(Change::PostChanged(p::PostChanged {
        post: Some(viewed(revision)),
    }))
}

fn likes() -> p::Update {
    update(Change::PostLikesChanged(p::PostLikesChanged { post_id: 7 }))
}

fn ring(user_id: i64) -> p::Update {
    update(Change::DailyAvailabilityChanged(
        p::DailyAvailabilityChanged { user_id },
    ))
}

fn removed(revision: u64) -> p::Update {
    update(Change::DailyRemoved(p::DailyRemoved {
        daily_id: 7,
        revision,
    }))
}

fn checkpoint(sql: &rusqlite::Connection) -> Vec<u8> {
    sql.query_row("SELECT checkpoint FROM recipient_updates_v1", [], |r| {
        r.get(0)
    })
    .unwrap()
}

fn disclosed(sql: &rusqlite::Connection) -> i64 {
    sql.query_row(
        "SELECT count(*) FROM publication_views_v1 WHERE session IS NOT NULL",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn foreign_policy_malformed_lifetime_and_incomplete_media_are_refused() {
    let mut v = viewed(1);
    v.audience = Some(p::SocialAudience {
        mode: 2,
        user_ids: vec![42],
    });
    assert!(post(v.clone(), "user:42", false).is_err());
    assert!(post(v.clone(), "user:8", false).is_ok());
    v.media.clear();
    assert!(post(v, "user:8", false).is_err());
    let Some(Change::DailyChanged(mut x)) = daily(now() - 60, 1).change else {
        panic!()
    };
    x.daily.as_mut().unwrap().expires_at = time(now());
    assert!(Requests::default()
        .add(Change::DailyChanged(x), "user:42")
        .is_err());
}

#[tokio::test]
async fn blocked_removal_and_monotonic_seen_survive_reopen_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let t = now() - 60;
    let scope = Scope::Daily(7);
    {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let initial = reader
            .publication_revision(&pass, scope, None)
            .await
            .unwrap();
        let seen = update(Change::DailySeenChanged(p::DailySeenChanged {
            daily_id: 7,
        }));
        let (step, (), revision) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"one", vec![seen, daily(t, 2), changed(3)]),
            timeout(
                PAGE_TIME,
                reader.publication_revision(&pass, scope, Some(initial))
            )
        );
        assert!(matches!(step, Ok(Step::Done)));
        assert!(revision.unwrap().unwrap() > initial);
        let post = Scope::Post(7);
        let prior = reader
            .publication_revision(&pass, post, None)
            .await
            .unwrap();
        let blocked = vec![p::Update::default(), changed(4), removed(5), removed(4)];
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"one", b"bad", blocked)
        );
        assert!(step.is_err());
        assert_eq!(
            reader
                .publication_revision(&pass, post, None)
                .await
                .unwrap(),
            prior
        );
        let sql = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(disclosed(&sql), 1);
        assert_eq!(checkpoint(&sql), b"one");
        server.close(client).await;
    }
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    let entries = vec![
        daily(t, 5),
        update(Change::PostRemoved(p::PostRemoved {
            post_id: 7,
            revision: u64::MAX,
        })),
    ];
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"one", b"next", entries)
    );
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(disclosed(&sql), 0);
    server.reset(&reader, &pass).await;
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(
            b"reset",
            b"end",
            vec![daily(t, 6), daily(t, 1), changed(u64::MAX)]
        )
    );
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(disclosed(&sql), 1);
    let merged = "SELECT seen AND revision=X'0000000000000006' AND removed=X'0000000000000005'
                  FROM publication_views_v1 WHERE kind=1";
    assert!(sql.query_row(merged, [], |r| r.get::<_, bool>(0)).unwrap());
    db.clear_principal("user:42").unwrap();
    assert!(reader
        .publication_revision(&pass, scope, None)
        .await
        .is_err());
    assert_eq!(disclosed(&sql), 0);
    server.close(client).await;
}

#[tokio::test]
async fn bounded_exact_reads_commit_together_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    for attempt in 0..4 {
        if attempt == 2 {
            fail_checkpoint(&sql);
        }
        if attempt == 3 {
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        }
        let entries = vec![changed(3), likes(), likes(), ring(8), ring(9), ring(8)];
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", entries).await;
            let req = p::BatchGetDailyAvailabilityRequest {
                user_ids: vec![8, 9],
            };
            let availability = vec![
                p::DailyAvailability {
                    user_id: 8,
                    has_active_dailies: true,
                    has_unseen_dailies: true,
                    next_expiry_at: time(now() + 60),
                },
                p::DailyAvailability {
                    user_id: if attempt == 0 { 8 } else { 9 },
                    ..Default::default()
                },
            ];
            let reply = p::BatchGetDailyAvailabilityResponse { availability };
            server
                .request(rpc::BATCH_GET_DAILY_AVAILABILITY, req)
                .await
                .send(Outcome::Payload(reply.encode_to_vec()))
                .unwrap();
            if attempt == 0 {
                return;
            }
            let tx = server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await;
            assert_eq!(disclosed(&sql), 0);
            let post = Some(viewed(if attempt == 1 { 2 } else { 4 }));
            tx.send(Outcome::Payload(
                p::GetPostResponse { post }.encode_to_vec(),
            ))
            .unwrap();
        });
        if attempt < 3 {
            assert!(step.is_err());
            assert_eq!(checkpoint(&sql), b"cut");
            assert_eq!(disclosed(&sql), 0);
        } else {
            assert!(matches!(step, Ok(Step::Done)));
            assert_eq!(disclosed(&sql), 3);
            let fresh = "SELECT liked AND likes=X'0000000000000004'
                         FROM publication_views_v1 WHERE kind=2";
            assert!(sql.query_row(fresh, [], |r| r.get::<_, bool>(0)).unwrap());
        }
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"next", b"miss", vec![changed(5), likes()])
            .await;
        let tx = server
            .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
            .await;
        assert_eq!(disclosed(&sql), 2);
        tx.send(Outcome::Error(RpcError {
            code: crate::ErrorCode::NotFound as i32,
            message: String::new(),
        }))
        .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(disclosed(&sql), 2);
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"miss", b"replay", vec![changed(5)])
    );
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(disclosed(&sql), 2);
    // A fresh GetPost can confirm the witnessed revision, not an older one.
    // NotFound suppressed replay without inventing a removal revision.
    for (revision, conflict) in [(4, false), (5, true), (5, false)] {
        let mut body = viewed(revision);
        if conflict {
            body.liked_by_me = false;
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"replay", b"restored", vec![likes()]).await;
            server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await
                .send(Outcome::Payload(
                    p::GetPostResponse { post: Some(body) }.encode_to_vec(),
                ))
                .unwrap();
        });
        if revision == 4 || conflict {
            assert!(step.is_err());
            assert_eq!(checkpoint(&sql), b"replay");
            assert_eq!(disclosed(&sql), 2);
        } else {
            assert!(matches!(step, Ok(Step::Done)));
            assert_eq!(checkpoint(&sql), b"restored");
            assert_eq!(disclosed(&sql), 3);
        }
    }
    server.close(client).await;
}

#[tokio::test]
async fn denial_fences_observation_and_late_positive_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    let scope = Scope::Daily(7);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![daily(now() - 90, 1), likes()])
            .await;
        deny(
            server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await,
        );
    });
    assert!(step.is_err());
    assert!(reader
        .publication_revision(&pass, scope, None)
        .await
        .is_err());
    assert_eq!(disclosed(&sql), 0);
    assert_eq!(checkpoint(&sql), b"cut");
    server.close(client).await;
}

#[tokio::test]
async fn repeat_withdrawal_while_get_post_is_held_fences_the_whole_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    let removal = update(Change::PostRemoved(p::PostRemoved {
        post_id: 7,
        revision: 2,
    }));
    let entries = vec![daily(now() - 60, 1), removal.clone(), likes()];
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"late", entries).await;
        let tx = server
            .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
            .await;
        let pos = reader.position(&pass).await.unwrap();
        let pos = reader.publication_fence(pos, &pass).await.unwrap();
        reader
            .withdraw_publications(pos, &pass, &[removal])
            .await
            .unwrap();
        let reply = p::GetPostResponse {
            post: Some(viewed(3)),
        };
        tx.send(Outcome::Payload(reply.encode_to_vec())).unwrap();
    });
    assert!(step.is_err());
    assert_eq!(checkpoint(&sql), b"cut");
    assert_eq!(disclosed(&sql), 0);
    server.close(client).await;
}
