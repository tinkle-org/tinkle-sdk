use super::*;

const CONTROL: i64 = PEER + 1;

fn script_bytes(f: &Fixture, method: &'static str, bytes: Vec<u8>) {
    f.state.lock().unwrap().account_data.viewer.response = Some((method, bytes));
}

async fn seed(client: &Client, f: &Fixture) -> usize {
    let mut control = data("unrelated disclosure", None);
    if let Some(user::UserType::Data(user)) = &mut control.user_type {
        user.id = CONTROL;
    }
    rows(f, vec![data("previous disclosure", None), control]);
    client
        .call_raw(
            messages::GET_HISTORY,
            GetHistoryRequest {
                target: target(),
                limit: 10,
                ..Default::default()
            }
            .encode_to_vec(),
            30_000,
        )
        .await
        .unwrap();
    let slots = stable_snapshot(|| client.local_users(OWNER, vec![PEER, CONTROL]))
        .await
        .unwrap();
    assert!(matches!(
        slots.as_slice(),
        [LocalUser::Visible { .. }, LocalUser::Visible { .. }]
    ));
    f.state.lock().unwrap().application_calls
}

async fn withdrawn(client: &Client, f: &Fixture, calls: usize, broad: bool) {
    let slots = stable_snapshot(|| client.local_users(OWNER, vec![PEER, CONTROL]))
        .await
        .unwrap();
    assert!(matches!(slots[0], LocalUser::Unknown { user_id: PEER }));
    if broad {
        assert!(matches!(slots[1], LocalUser::Unknown { user_id: CONTROL }));
    } else {
        assert!(matches!(
            &slots[1],
            LocalUser::Visible { profile }
                if profile.name.as_deref() == Some("unrelated disclosure")
        ));
    }
    assert_eq!(f.state.lock().unwrap().application_calls, calls + 1);
}

#[tokio::test]
async fn typed_carrier_codec_and_wire_size_errors_retain_broad_withdrawal() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("typed-carrier.sqlite")).await;
    let mut malformed = SendVoteResponse {
        users: vec![data("not a disclosure", None)],
        ..Default::default()
    }
    .encode_to_vec();
    malformed.push(0xff);
    for (bytes, oversized) in [
        (malformed, false),
        (vec![0; syntra_core::MAX_FRAME_BYTES], true),
    ] {
        let calls = seed(&client, &f).await;
        script_bytes(&f, messages::SEND_VOTE, bytes);
        let error = client
            .messages()
            .send_vote(SendVoteRequest {
                target: target(),
                message_id: 1,
                ..Default::default()
            })
            .await
            .unwrap_err();
        if oversized {
            assert_eq!(error.code(), ErrorCode::ResourceExhausted);
        } else {
            assert!(matches!(error, TinkleError::Codec(_)));
        }
        withdrawn(&client, &f, calls, true).await;
    }
    client.stop().await;
}

#[cfg(tinkle_async_actions)]
#[tokio::test]
async fn rejected_send_status_withdraws_without_publishing_or_retrying() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("status-carrier.sqlite")).await;
    for (bytes, broad, oversized) in [
        (
            GetSendStatusResponse {
                send_status: Some(SendStatus {
                    target: target(),
                    idempotency_key: 9,
                    revision: 1,
                    state: SendState::Pending as i32,
                    ..Default::default()
                }),
                messages: vec![body()], // Pending cannot disclose accepted bodies.
                users: vec![data("not a disclosure", None)],
                ..Default::default()
            }
            .encode_to_vec(),
            false,
            false,
        ),
        (vec![], true, false), // Empty protobuf: no receipt and no identifiable peer.
        (vec![0xff], true, false),
        (vec![0; syntra_core::MAX_FRAME_BYTES], true, true),
    ] {
        let calls = seed(&client, &f).await;
        script_bytes(&f, messages::GET_SEND_STATUS, bytes);
        let error = client
            .messages()
            .get_send_status(
                GetSendStatusRequest {
                    target: target(),
                    idempotency_key: 9,
                },
                None,
            )
            .await
            .unwrap_err();
        if oversized {
            assert_eq!(error.code(), ErrorCode::ResourceExhausted);
        } else {
            assert!(matches!(error, TinkleError::Codec(_)));
        }
        withdrawn(&client, &f, calls, broad).await;
    }
    client.stop().await;
}

#[cfg(tinkle_async_actions)]
#[tokio::test]
async fn malformed_send_status_refetch_still_withdraws_stale_disclosures() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (client, _) = manual(&f, &dir.path().join("status-refetch.sqlite")).await;
    let calls = seed(&client, &f).await;
    reply(
        &f,
        messages::GET_SEND_STATUS,
        GetSendStatusResponse {
            send_status: Some(SendStatus {
                target: target(),
                idempotency_key: 9,
                revision: 1,
                state: SendState::Pending as i32,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let gate = arm(&f, messages::GET_SEND_STATUS);
    let facade = client.messages();
    let mut read = Box::pin(facade.get_send_status(
        GetSendStatusRequest {
            target: target(),
            idempotency_key: 9,
        },
        None,
    ));
    tokio::select! {
        _ = &mut read => panic!("status read finished before the held reply"),
        entered = timeout(WAIT, gate.entered.notified()) => entered.unwrap(),
    }
    let host = f
        .state
        .lock()
        .unwrap()
        .live_hosts
        .iter()
        .rev()
        .filter_map(std::sync::Weak::upgrade)
        .find(|host| !host.is_closed())
        .unwrap();
    host.notify(
        prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.SendStatusChanged".into(),
            value: SendStatusChanged {
                target: target(),
                idempotency_key: 9,
                revision: 2,
            }
            .encode_to_vec(),
        }
        .encode_to_vec(),
    )
    .await
    .unwrap();
    timeout(WAIT, async {
        loop {
            if matches!(
                client.next_event().await.unwrap(),
                tinkle_sdk::SyncEvent::SendStatusChanged(_)
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    script_bytes(&f, messages::GET_SEND_STATUS, vec![0xff]);
    gate.released.notify_one();
    assert!(matches!(
        timeout(WAIT, read).await.unwrap(),
        Err(TinkleError::Codec(_))
    ));
    withdrawn(&client, &f, calls + 1, true).await;
    client.stop().await;
}

#[tokio::test]
async fn rejected_thread_pages_withdraw_without_publishing_or_retrying() {
    let f = Fixture::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("thread-carrier.sqlite");
    let (client, _) = manual(&f, &path).await;
    let thread = client.chat(ChatId::Room(5)).unwrap().thread(1).unwrap();
    for (bytes, expected) in [
        (
            ListThreadMessagesResponse {
                users: vec![data("oversized sidecars", None); 513],
                ..Default::default()
            }
            .encode_to_vec(),
            "sidecar",
        ),
        (vec![0xff], "codec"),
        (vec![0; syntra_core::MAX_FRAME_BYTES], "size"),
    ] {
        let calls = seed(&client, &f).await;
        script_bytes(&f, messages::LIST_THREAD_MESSAGES, bytes);
        let result = client
            .messages()
            .list_thread_messages(ListThreadMessagesRequest {
                target: target(),
                message_id: 1,
                limit: 10,
                ..Default::default()
            })
            .await;
        match expected {
            "codec" => assert!(matches!(result, Err(TinkleError::Codec(_)))),
            "size" => assert_eq!(result.unwrap_err().code(), ErrorCode::ResourceExhausted),
            // A bad sidecar alone cannot rewrite the underlying service receipt.
            "sidecar" => assert!(result.unwrap().messages.is_empty()),
            _ => unreachable!(),
        }
        let local = thread.local_messages(None, 10).await.unwrap();
        assert!(local.replies.is_empty());
        withdrawn(&client, &f, calls, true).await;
    }
    client.stop().await;
}
