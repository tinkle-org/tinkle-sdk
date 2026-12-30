//! Exercise the role-scoped Rust contract without a consumer presentation path.
use super::*;
use tinkle_sdk_schema::methods::helpservice as h;

fn note() -> p::EditUserInfoRequest {
    p::EditUserInfoRequest {
        user: Some(p::UserInput { user_id: 7 }),
        message: "📝 fixture".into(),
        entities: vec![p::Entity {
            r#type: p::EntityType::Bold as i32,
            offset: 3,
            length: 7,
            ..Default::default()
        }],
    }
}

fn info() -> p::WorkforceUserInfo {
    p::WorkforceUserInfo {
        user: Some(user()),
        premium: false,
        message: note().message,
        entities: note().entities,
    }
}

fn edit(id: i64) -> p::EditUserInfoResponse {
    p::EditUserInfoResponse {
        user_info: Some(info()),
        updates: vec![p::Update {
            change: Some(Change::WorkforceUserInfoChanged(
                p::WorkforceUserInfoChanged { user_id: id },
            )),
        }],
    }
}

#[tokio::test]
async fn staff_receipts_bind_the_subject_and_never_publish_notes() {
    let db = Arc::new(crate::Storage::open_in_memory().unwrap());
    let (client, host, mut calls) = connected(Some(db.clone())).await;
    let req = note().encode_to_vec();
    let before = client.live_mgr().await.unwrap().action_hint_revision();
    let out = exchange(
        &mut calls,
        h::EDIT_USER_INFO,
        &req,
        edit(7).encode_to_vec(),
        async { Ok(client.help().edit_user_info(note()).await?.encode_to_vec()) },
    )
    .await
    .unwrap();
    let got = p::EditUserInfoResponse::decode(out.as_slice()).unwrap();
    assert_eq!(got.user_info, Some(info()));
    assert!(got.updates.is_empty());
    let get = p::GetUserInfoRequest { user: note().user };
    let read = p::GetUserInfoResponse {
        user_info: Some(info()),
    };
    assert_eq!(
        exchange(
            &mut calls,
            h::GET_USER_INFO,
            &get.encode_to_vec(),
            read.encode_to_vec(),
            async { Ok(client.help().get_user_info(get).await?.encode_to_vec()) }
        )
        .await
        .unwrap(),
        read.encode_to_vec()
    );
    let mut changed = info();
    changed.entities[0].length = 1;
    let mut foreign = info();
    foreign.user = Some(p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 8,
            ..Default::default()
        })),
    });
    for invalid in [
        edit(8).encode_to_vec(),
        edit(7).encode_to_vec().repeat(2),
        p::EditUserInfoResponse {
            user_info: Some(changed),
            ..Default::default()
        }
        .encode_to_vec(),
        p::EditUserInfoResponse {
            user_info: Some(foreign),
            ..Default::default()
        }
        .encode_to_vec(),
        p::EditUserInfoResponse {
            user_info: Some(p::WorkforceUserInfo {
                message: "another".into(),
                ..info()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
        wire::joined([edit(7).encode_to_vec(), addition(2)]),
    ] {
        let result = exchange(
            &mut calls,
            h::EDIT_USER_INFO,
            &req,
            invalid,
            client.call_raw(h::EDIT_USER_INFO, req.clone(), 3000),
        )
        .await;
        assert!(matches!(result, Err(TinkleError::Codec(_))));
    }
    assert_eq!(
        client.live_mgr().await.unwrap().action_hint_revision(),
        before
    );
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn staff_edits_reject_ambiguous_targets_split_utf16_and_denied_writes() {
    let (client, host, calls) = connected(None).await;
    let req = note().encode_to_vec();
    let mut bad = note();
    bad.entities[0].offset = 1;
    for bytes in [
        req.repeat(2),
        bad.encode_to_vec(),
        p::EditUserInfoRequest {
            user: None,
            ..note()
        }
        .encode_to_vec(),
        p::EditUserInfoRequest {
            message: String::new(),
            entities: vec![],
            ..note()
        }
        .encode_to_vec(),
    ] {
        assert!(matches!(
            client.call_raw(h::EDIT_USER_INFO, bytes, 100).await,
            Err(TinkleError::Codec(_))
        ));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
    for (method, bytes) in [
        (
            h::GET_USER_INFO,
            p::GetUserInfoRequest { user: note().user }.encode_to_vec(),
        ),
        (h::EDIT_USER_INFO, req),
    ] {
        // A terminal permission denial can retire the Returning connection.
        let (client, host, mut calls) = connected(None).await;
        let (result, ()) = tokio::join!(client.call_raw(method, bytes.clone(), 3000), async {
            let (sent, reply) = tokio::time::timeout(WAIT, calls.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sent.method, method);
            assert_eq!(sent.payload, bytes);
            reply
                .send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::PermissionDenied as i32,
                    message: note().message,
                }))
                .unwrap();
        });
        let error = result.unwrap_err();
        assert_eq!(error.code(), crate::ErrorCode::PermissionDenied);
        assert!(!error.to_string().contains("fixture"));
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}
