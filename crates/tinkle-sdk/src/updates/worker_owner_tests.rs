use super::*;

async fn hidden(f: &Fixture, db: &Connection, checkpoint: &[u8]) {
    until(async || {
        f.client.cloud_sync_status().await == CloudSyncStatus::CaughtUp
            && progress(db) == (checkpoint.to_vec(), 0, 0)
    })
    .await;
    Selector::Owner.withdrawn(db);
    assert_eq!(Selector::Owner.projection(&f.client).await.unwrap(), None);
    assert!(matches!(
        f.client.local_user_profile(OWNER, OWNER).await.unwrap(),
        LocalUser::Unknown { user_id: OWNER }
    ));
    assert_eq!(
        f.client.session_status().await.authorization,
        SessionAuthorization::Active
    );
}

#[tokio::test(flavor = "current_thread")]
async fn owner_not_found_settles_without_disclosure_and_withheld_phone_repairs_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let mut f = Fixture::open(path, store.clone(), Selector::Owner, false).await;
    let db = Connection::open(path).unwrap();
    populate(&f.client, &db).await;
    f.client.start_committed_sync().await.unwrap();
    caught_up(&f.client, &db, b"cut").await;
    f.page(Selector::Owner, b"missing").await;
    let read = f.pending(&db, Selector::Owner, b"missing").await;
    read.reply
        .send(Outcome::Error(RpcError {
            code: syntra_core::ErrorCode::NotFound as i32,
            message: String::new(),
        }))
        .unwrap();
    hidden(&f, &db, b"missing").await;

    f.page(Selector::Owner, b"withheld").await;
    let read = f.pending(&db, Selector::Owner, b"withheld").await;
    let work = obligations(&db);
    let mut user = p::GetUserCompleteResponse::decode(&*read.payload).unwrap();
    user.phone_number = None;
    user.about = Some("not disclosed".into());
    let mut malformed = user.encode_to_vec();
    malformed.extend_from_slice(&[8, 42]); // duplicate singular owner
    read.reply.send(Outcome::Payload(malformed)).unwrap();
    let retry = f.read().await;
    assert_eq!(obligations(&db), work);
    Selector::Owner.withdrawn(&db);
    retry
        .reply
        .send(Outcome::Error(RpcError {
            code: syntra_core::ErrorCode::Unavailable as i32,
            message: "not found".into(),
        }))
        .unwrap();
    let late = f.read().await;
    assert_eq!(obligations(&db), work);
    assert_eq!(progress(&db), (b"withheld".to_vec(), 2, 1));
    f.close().await;
    drop((late, db));

    let mut f = Fixture::open(path, store, Selector::Owner, true).await;
    let db = Connection::open(path).unwrap();
    f.client.start_committed_sync().await.unwrap();
    let fresh = f.pending(&db, Selector::Owner, b"withheld").await;
    assert_eq!(obligations(&db), work);
    fresh
        .reply
        .send(Outcome::Payload(user.encode_to_vec()))
        .unwrap();
    hidden(&f, &db, b"withheld").await;
    assert_eq!(f.gate.plan.lock().unwrap().cuts, 0);
    f.page(Selector::Owner, b"visible").await;
    f.pending(&db, Selector::Owner, b"visible").await.succeed();
    caught_up(&f.client, &db, b"visible").await;
    f.close().await;
}
