use super::*;
use p::list_updates_response::Result as Page;

#[path = "continuation.rs"]
mod continuation;

fn availability(expires: Option<i64>) -> Outcome {
    Outcome::Payload(
        p::BatchGetDailyAvailabilityResponse {
            availability: vec![p::DailyAvailability {
                user_id: 8,
                has_active_dailies: expires.is_some(),
                has_unseen_dailies: expires.is_some(),
                next_expiry_at: expires.and_then(time),
            }],
        }
        .encode_to_vec(),
    )
}

async fn ring_request(server: &mut Gateway) -> tokio::sync::oneshot::Sender<Outcome> {
    server
        .request(
            rpc::BATCH_GET_DAILY_AVAILABILITY,
            p::BatchGetDailyAvailabilityRequest { user_ids: vec![8] },
        )
        .await
}

fn state(token: &'static [u8]) -> p::UpdateState {
    p::UpdateState {
        checkpoint: token.into(),
    }
}

async fn poll(server: &mut Gateway, after: &'static [u8], page: Page) {
    server
        .request(
            LIST_UPDATES,
            p::ListUpdatesRequest {
                after_checkpoint: after.into(),
                limit: LIMIT,
            },
        )
        .await
        .send(Outcome::Payload(
            p::ListUpdatesResponse { result: Some(page) }.encode_to_vec(),
        ))
        .unwrap();
}

// Run the foreground owner, including discovery, admission and completion,
// rather than seeding a repaired projection or driving individual reads.
async fn supervise(db: Arc<Storage>, reset: bool, serve: impl AsyncFnOnce(&mut Gateway)) {
    let (client, mut server) = connected(db).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    let mgr = reader.live_mgr().await.unwrap();
    let mut status = mgr.cloud_status.subscribe();
    timeout(PAGE_TIME, async {
        let pass = reader.cloud_pass(&mgr, "user:42".into(), (0, 0));
        if reset {
            let (result, ()) = tokio::join!(pass, serve(&mut server));
            result.unwrap();
            assert_ne!(status.borrow().status, Status::CaughtUp);
        } else {
            tokio::select! {
                result = pass => panic!("premature pass exit: {result:?}"),
                _ = async {
                    serve(&mut server).await;
                    let result = status.wait_for(|s| matches!(s.status, Status::CaughtUp | Status::Failed)).await.unwrap();
                    assert_eq!(result.status, Status::CaughtUp);
                } => {}
            }
        }
    }).await.unwrap();
    server.close(client).await;
}

async fn discovery(server: &mut Gateway) {
    server
        .dialogs(None)
        .await
        .send(Outcome::Payload(vec![]))
        .unwrap();
    benefits_tests::empty_inventory(server).await;
}

#[tokio::test]
async fn reset_and_quiet_reconnect_reauthorize_known_items_and_rings_without_hints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    let t = now() - 60;
    supervise(open(), false, async |s| {
        s.request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await
            .send(Outcome::Payload(
                p::GetUpdateStateResponse {
                    state: Some(state(b"cut")),
                }
                .encode_to_vec(),
            ))
            .unwrap();
        discovery(s).await;
        let seen = |daily_id| update(Change::DailySeenChanged(p::DailySeenChanged { daily_id }));
        s.page(
            b"cut",
            b"next",
            vec![ring(8), changed(3), daily(t, 2), seen(7), seen(99)],
        )
        .await;
        let held = ring_request(s).await;
        assert_eq!(checkpoint(&sql), b"cut");
        assert_eq!(disclosed(&sql), 0);
        held.send(availability(Some(now() + 600))).unwrap();
    })
    .await;
    assert_eq!(disclosed(&sql), 3);
    supervise(open(), true, async |s| {
        poll(
            s,
            b"next",
            Page::ResetRequired(p::UpdateResetRequired {
                baseline: Some(state(b"reset")),
            }),
        )
        .await;
    })
    .await;
    assert_eq!(disclosed(&sql), 0);
    for rebuild in [true, false] {
        supervise(open(), false, async |s| {
            if rebuild {
                discovery(s).await;
            }
            poll(s, b"reset", Page::CaughtUp(state(b"reset"))).await;
            let held = ring_request(s).await;
            assert_eq!(checkpoint(&sql), b"reset");
            assert_eq!(disclosed(&sql), 0);
            held.send(availability(rebuild.then(|| now() + 600)))
                .unwrap();
            let Some(Change::DailyChanged(body)) = daily(t, 3).change else {
                panic!()
            };
            s.request(rpc::GET_DAILY, p::GetDailyRequest { daily_id: 7 })
                .await
                .send(Outcome::Payload(
                    p::GetDailyResponse { daily: body.daily }.encode_to_vec(),
                ))
                .unwrap();
            let held = s
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await;
            assert_eq!(disclosed(&sql), 0);
            held.send(if rebuild {
                Outcome::Payload(
                    p::GetPostResponse {
                        post: Some(viewed(4)),
                    }
                    .encode_to_vec(),
                )
            } else {
                Outcome::Error(RpcError {
                    code: crate::ErrorCode::NotFound as i32,
                    message: String::new(),
                })
            })
            .unwrap();
        })
        .await;
        let active: bool = sql.query_row(
            "SELECT unseen AND expires IS NOT NULL FROM publication_views_v1 WHERE kind=3 AND item=8",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(active, rebuild);
        assert_eq!(disclosed(&sql), if rebuild { 3 } else { 2 });
        assert!(sql
            .query_row(
                "SELECT seen AND revision=X'0000000000000003' AND session IS NOT NULL
            FROM publication_views_v1 WHERE kind=1 AND item=7",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
        let likes: bool = sql
            .query_row(
                "SELECT liked AND likes=X'0000000000000004' AND session IS NOT NULL
            FROM publication_views_v1 WHERE kind=2 AND item=7",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(likes, rebuild);
        assert_eq!(checkpoint(&sql), b"reset");
    }
}

#[tokio::test]
async fn reopen_refuses_stale_or_denied_detail_and_never_reads_removed_or_expired_items() {
    use tinkle_sdk_storage::updates::publications::Observation;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let mut expired = daily(now() - 90000, 1);
        let Some(Change::DailyChanged(v)) = expired.change.as_mut() else {
            panic!()
        };
        v.daily.as_mut().unwrap().daily_id = 9;
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(
                b"cut",
                b"next",
                vec![daily(now() - 90, 1), removed(2), expired, changed(4)]
            )
        );
        assert!(matches!(step, Ok(Step::Done)));
        assert_eq!(disclosed(&sql), 1);
        let (session, _) = reader
            .session_state
            .preference_epoch(reader.call_generation.as_ref().unwrap())
            .unwrap();
        let deployment = reader.recipient_deployment().await.unwrap();
        let local = |epoch, scope| {
            db.recipient_publication_observation(
                &pass.principal,
                pass.incarnation,
                &deployment,
                epoch,
                scope,
            )
            .unwrap()
        };
        assert_eq!(local(session, Scope::Daily(7)), None);
        assert_eq!(local(session, Scope::Daily(9)), None);
        assert_eq!(local(session ^ 1, Scope::Post(7)), None);
        assert_eq!(
            local(session, Scope::Post(7)),
            Some(Observation::Post {
                revision: 4,
                likes: 4,
                liked: true
            })
        );
        server.close(client).await;
    }
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    for stale in [true, false] {
        let pos = reader.position(&pass).await.unwrap();
        let (result, ()) = tokio::join!(rebuild(&reader, &pass, pos), async {
            let held = server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await;
            assert_eq!(disclosed(&sql), 0);
            if stale {
                held.send(Outcome::Payload(
                    p::GetPostResponse {
                        post: Some(viewed(3)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            } else {
                deny(held);
            }
        });
        assert!(result.is_err());
        assert_eq!(checkpoint(&sql), b"next");
        assert_eq!(disclosed(&sql), 0);
    }
    assert!(reader
        .publication_revision(&pass, Scope::Post(7), None)
        .await
        .is_err());
    server.close(client).await;
}

#[tokio::test]
async fn expiry_wakes_daily_and_ring_without_a_push_or_post_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    let expires = now() + 3;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"cut",
                b"next",
                vec![daily(expires - 86400, 1), ring(8), changed(1)],
            )
            .await;
        ring_request(&mut server)
            .await
            .send(availability(Some(expires)))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(disclosed(&sql), 3);
    let clock = async |scope| {
        reader
            .publication_revision(&pass, scope, None)
            .await
            .unwrap()
    };
    let post = clock(Scope::Post(7)).await;
    let expire = async |scope| {
        let before = clock(scope).await;
        let after = reader
            .publication_revision(&pass, scope, Some(before))
            .await
            .unwrap();
        assert_eq!(after, before + 1);
    };
    timeout(Duration::from_secs(8), async {
        tokio::join!(expire(Scope::Daily(7)), expire(Scope::Availability(8)));
    })
    .await
    .unwrap();
    assert_eq!(clock(Scope::Post(7)).await, post);
    assert_eq!(disclosed(&sql), 1);
    assert_eq!(checkpoint(&sql), b"next");
    server.close(client).await;
}

#[tokio::test]
async fn newer_daily_change_while_availability_is_held_retires_the_reply() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    let t = now() - 60;
    let stop = client
        .watch_publication_invalidation(42, crate::publications::Kind::Daily, 7)
        .unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"late", vec![ring(8), daily(t, 1)])
            .await;
        let held = ring_request(&mut server).await;
        // The old media must be discarded before the page can finish.
        timeout(PAGE_TIME, stop).await.unwrap();
        let pos = reader.withdrawal_position(&pass).await.unwrap();
        reader
            .withdraw_publications(pos, &pass, &[daily(t, 2)])
            .await
            .unwrap();
        held.send(availability(Some(now() + 60))).unwrap();
    });
    assert!(step.is_err());
    assert_eq!(checkpoint(&sql), b"cut");
    assert_eq!(disclosed(&sql), 0);
    server.close(client).await;
}

#[tokio::test]
async fn equal_revision_conflicts_survive_reopen_and_only_fresh_likes_wake_the_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let t = now() - 60;
    {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![daily(t, 2), changed(3)])
        );
        assert!(matches!(step, Ok(Step::Done)));
        server.close(client).await;
    }
    let db = open();
    let (client, reader, pass, mut server) = start(&db).await;
    let sql = rusqlite::Connection::open(path).unwrap();
    let scope = Scope::Post(7);
    let foreign = Pass {
        principal: "user:8".into(),
        ..pass.clone()
    };
    assert!(reader
        .publication_revision(&foreign, scope, None)
        .await
        .is_err());
    let mut conflict = daily(t, 2);
    let Some(Change::DailyChanged(item)) = conflict.change.as_mut() else {
        panic!()
    };
    item.daily.as_mut().unwrap().media.as_mut().unwrap().file_id = 1000;
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"next", b"bad", vec![changed(4), daily(t, 3), conflict])
    );
    assert!(step.is_err());
    assert_eq!(checkpoint(&sql), b"next");
    let mut other = viewed(4);
    other.like_count = 5;
    let conflicting = update(Change::PostChanged(p::PostChanged { post: Some(other) }));
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"next", b"bad", vec![changed(5), changed(4), conflicting])
    );
    assert!(step.is_err());
    assert_eq!(checkpoint(&sql), b"next");
    server.reset(&reader, &pass).await;
    let prior = reader
        .publication_revision(&pass, scope, None)
        .await
        .unwrap();
    for revision in [3, 4] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(b"reset", b"fresh", vec![likes(), likes()])
                .await;
            let tx = server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await;
            assert_eq!(disclosed(&sql), 0);
            assert_eq!(
                reader
                    .publication_revision(&pass, scope, None)
                    .await
                    .unwrap(),
                prior
            );
            let mut post = viewed(revision);
            post.like_count = 0;
            post.liked_by_me = false;
            tx.send(Outcome::Payload(
                p::GetPostResponse { post: Some(post) }.encode_to_vec(),
            ))
            .unwrap();
        });
        if revision == 3 {
            assert!(step.is_err());
            assert_eq!(checkpoint(&sql), b"reset");
            assert_eq!(disclosed(&sql), 0);
        } else {
            // The likes hint did not authorize the independent reset Daily.
            assert!(matches!(step, Ok(Step::Done)));
            assert!(more_due(&reader, &pass).await.unwrap());
            let committed = timeout(
                PAGE_TIME,
                reader.publication_revision(&pass, scope, Some(prior)),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(committed, prior + 1);
            assert_eq!(checkpoint(&sql), b"fresh");
            assert!(sql.query_row(
                "SELECT NOT liked AND likes=zeroblob(8) FROM publication_views_v1 WHERE kind=2 AND item=7",
                [], |r| r.get::<_,bool>(0),
            ).unwrap());
        }
    }
    server.close(client).await;
}
