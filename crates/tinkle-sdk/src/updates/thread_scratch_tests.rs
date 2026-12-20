use super::*;

const PRIVATE: &str = "private staged thread body 81b2b163";

fn access(key: &str) -> Change {
    Change::ConversationAccessChanged(p::ConversationAccessChanged {
        target: target(key),
    })
}

fn exact(id: i64) -> p::Message {
    let mut m = body(DM, id, 3);
    m.message = PRIVATE.into();
    m
}

async fn first_turn(calls: &mut Calls) {
    let mut edge = None;
    for chunk in (100..220).rev().collect::<Vec<_>>().chunks(4) {
        let page = p::ListThreadMessagesResponse {
            messages: chunk.iter().map(|&id| body(DM, id, 2)).collect(),
            count: 120,
            ..Default::default()
        };
        list_page(calls, DM, edge, page).await;
        edge = chunk.last().copied();
    }
    list_page(
        calls,
        DM,
        edge,
        p::ListThreadMessagesResponse {
            count: 120,
            ..Default::default()
        },
    )
    .await;
    let ids: Vec<_> = [ROOT].into_iter().chain((121..220).rev()).collect();
    bodies(calls, DM, &ids, ids.iter().copied().map(exact).collect()).await;
}

async fn last_batch(calls: &mut Calls) {
    let ids: Vec<_> = (100..121).rev().collect();
    bodies(calls, DM, &ids, ids.iter().copied().map(exact).collect()).await;
}

fn assert_private(f: &Fixture, staged: i64) {
    for table in [
        "recipient_thread_work",
        "recipient_thread_batches",
        "recipient_thread_scopes",
    ] {
        let count = f
            .sql
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, staged, "{table}");
    }
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    // Include any uncheckpointed WAL frames, not just rows visible via SQL.
    for entry in std::fs::read_dir(f.dir.path()).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        assert!(!bytes
            .windows(PRIVATE.len())
            .any(|w| w == PRIVATE.as_bytes()));
    }
}

#[tokio::test]
async fn repeated_access_fences_old_read_but_preserves_unrelated_exact_work() {
    let mut f = Fixture::new().await;
    let changes = vec![access(ROOM), changed(DM)];
    let result = f.step(changes.clone(), first_turn).await;
    assert!(matches!(result, Ok(Step::More)));
    f.checkpoint(b"cut").await;
    assert_private(&f, 1);
    let generation = f.db.capture_message_scope(USER, ROOM).unwrap().generation();
    let mut f = Fixture::open(f.close().await, 48).await;
    let stale = f.reader.position(&f.pass).await.unwrap();
    let db = f.db.clone();
    let result = f
        .step(changes, async move |calls| {
            last_batch(calls).await;
            let (req, reply) = calls.recv().await.unwrap();
            assert_eq!(req.method, tinkle_sdk_schema::sync::GET_HISTORY_METHOD);
            assert_eq!(
                p::GetHistoryRequest::decode(req.payload.as_slice())
                    .unwrap()
                    .target,
                target(ROOM)
            );
            assert!(db.capture_message_scope(USER, ROOM).unwrap().generation() > generation);
            assert!(stale
                .commit(
                    &db,
                    Transition::Page {
                        next: b"stale",
                        partial: false,
                        applied: &Applied::default()
                    },
                    || true
                )
                .is_err());
            assert!(db.cached_message_ids(USER, DM).unwrap().is_empty());
            reply
                .send(
                    p::GetHistoryResponse {
                        messages: vec![body(ROOM, ROOT, 1)],
                        count: 1,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
                .unwrap();
        })
        .await;
    assert!(matches!(result, Ok(Step::Rescan)));
    f.checkpoint(b"next").await;
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap().len(), 121);
    assert_eq!(f.db.cached_message_ids(USER, ROOM).unwrap(), [ROOT]);
    f.close().await;
}

#[tokio::test]
async fn cancelled_exact_read_leaves_only_sealed_scratch_until_access_loss_or_wipe() {
    for wipe in [false, true] {
        let mut f = Fixture::new().await;
        assert!(matches!(
            f.step(vec![changed(DM)], first_turn).await,
            Ok(Step::More)
        ));
        let (started, waiting) = oneshot::channel();
        let late = tokio::select! {
            _=f.step(vec![changed(DM)],async move |calls|{
                let (req,reply)=calls.recv().await.unwrap();
                assert_eq!(req.method,GET_MESSAGES);
                started.send(reply).unwrap();
                std::future::pending::<()>().await;
            })=>panic!("unexpected completion"),
            reply=waiting=>reply.unwrap(),
        };
        f.checkpoint(b"cut").await;
        assert_private(&f, 1);
        if wipe {
            f.db.clear_principal(USER).unwrap();
        } else {
            f.reader
                .position(&f.pass)
                .await
                .unwrap()
                .quarantine(&f.db, &[DM.to_owned()], || true)
                .unwrap();
            f.checkpoint(b"cut").await;
        }
        let _ = late.send(
            p::GetMessagesResponse {
                messages: (100..121).map(exact).collect(),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        tokio::task::yield_now().await;
        assert_private(&f, 0);
        f.close().await;
    }
}

#[tokio::test]
async fn replaced_staged_batch_cannot_publish_or_advance() {
    let mut f = Fixture::new().await;
    assert!(matches!(
        f.step(vec![changed(DM)], first_turn).await,
        Ok(Step::More)
    ));
    f.sql
        .execute(
            "UPDATE recipient_thread_batches SET bodies=zeroblob(length(bodies))",
            [],
        )
        .unwrap();
    assert!(f.step(vec![changed(DM)], last_batch).await.is_err());
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.checkpoint(b"cut").await;
    f.close().await;
}
