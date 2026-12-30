use super::*;

fn detail(t: i64, seen: bool) -> p::Daily {
    let Some(Change::DailyChanged(item)) = daily(t, 2).change else {
        panic!()
    };
    let mut body = item.daily.unwrap();
    body.seen = seen;
    body
}

#[tokio::test]
async fn seen_marker_and_equal_revision_body_commute_across_reopen() {
    for marker_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let t = now() - 60;
        {
            let db = open();
            let (client, reader, pass, mut server) = start(&db).await;
            let marker = update(Change::DailySeenChanged(p::DailySeenChanged {
                daily_id: 7,
            }));
            let body = update(Change::DailyChanged(p::DailyChanged {
                daily: Some(detail(t, !marker_first)),
            }));
            let (first, last) = if marker_first {
                (marker, body)
            } else {
                (body, marker)
            };
            for (prior, next, entry) in [
                (b"cut".as_slice(), b"first".as_slice(), first),
                (b"first", b"next", last),
            ] {
                let (step, ()) = tokio::join!(
                    reader.update_step(&pass, true),
                    server.page(prior, next, vec![entry])
                );
                assert!(matches!(step, Ok(Step::Done)));
            }
            server.close(client).await;
        }
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            poll(&mut server, b"next", Page::CaughtUp(state(b"next"))).await;
            server
                .request(rpc::GET_DAILY, p::GetDailyRequest { daily_id: 7 })
                .await
                .send(Outcome::Payload(
                    p::GetDailyResponse {
                        daily: Some(detail(t, marker_first)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        });
        assert!(matches!(step, Ok(Step::Done)));
        let sql = rusqlite::Connection::open(path).unwrap();
        assert!(sql
            .query_row(
                "SELECT seen AND session IS NOT NULL AND revision=X'0000000000000002'
            FROM publication_views_v1 WHERE kind=1 AND item=7",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
        assert_eq!(checkpoint(&sql), b"next");
        server.close(client).await;
    }
}

#[tokio::test]
async fn held_equal_read_cannot_cross_miss_but_next_session_can_reauthorize() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", vec![changed(4)])
        );
        assert!(matches!(step, Ok(Step::Done)));
        server.close(client).await;
    }
    for held in [true, false] {
        let db = open();
        let (client, reader, pass, mut server) = start(&db).await;
        assert!(more_due(&reader, &pass).await.unwrap());
        let pos = reader.position(&pass).await.unwrap();
        let (result, ()) = tokio::join!(rebuild(&reader, &pass, pos), async {
            let reply = server
                .request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
                .await;
            if held {
                // Model a competing definitive miss at this very checkpoint.
                reader
                    .withdrawal_position(&pass)
                    .await
                    .unwrap()
                    .withhold_publication(&db, Scope::Post(7), 0, || true)
                    .unwrap();
            }
            reply
                .send(Outcome::Payload(
                    p::GetPostResponse {
                        post: Some(viewed(4)),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
        });
        assert_eq!(result.is_err(), held);
        assert_eq!(disclosed(&sql), if held { 0 } else { 1 });
        assert!(!more_due(&reader, &pass).await.unwrap());
        assert_eq!(checkpoint(&sql), b"next");
        server.close(client).await;
    }
}

async fn confirm_inactive(server: &mut Gateway, ids: std::ops::RangeInclusive<i64>) {
    let req = p::BatchGetDailyAvailabilityRequest {
        user_ids: ids.collect(),
    };
    let availability = req
        .user_ids
        .iter()
        .map(|&user_id| p::DailyAvailability {
            user_id,
            ..Default::default()
        })
        .collect();
    server
        .request(rpc::BATCH_GET_DAILY_AVAILABILITY, req)
        .await
        .send(Outcome::Payload(
            p::BatchGetDailyAvailabilityResponse { availability }.encode_to_vec(),
        ))
        .unwrap();
}

#[tokio::test]
async fn quiet_repair_requires_another_bounded_turn_then_a_miss_settles_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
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
        poll(
            s,
            b"cut",
            Page::Partial(p::UpdateBatch {
                updates: (1..=32).map(ring).collect(),
                next_state: Some(state(b"one")),
            }),
        )
        .await;
        confirm_inactive(s, 1..=32).await;
        s.page(b"one", b"next", vec![ring(33), changed(1)]).await;
        confirm_inactive(s, 33..=33).await;
    })
    .await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    supervise(open(), false, async |s| {
        poll(s, b"next", Page::CaughtUp(state(b"next"))).await;
        confirm_inactive(s, 1..=32).await;
        poll(s, b"next", Page::CaughtUp(state(b"next"))).await;
        assert_eq!(disclosed(&sql), 32);
        confirm_inactive(s, 33..=33).await;
        s.request(rpc::GET_POST, p::GetPostRequest { post_id: 7 })
            .await
            .send(Outcome::Error(RpcError {
                code: crate::ErrorCode::NotFound as i32,
                message: String::new(),
            }))
            .unwrap();
    })
    .await;
    assert_eq!(disclosed(&sql), 33);
    assert_eq!(checkpoint(&sql), b"next");
}
