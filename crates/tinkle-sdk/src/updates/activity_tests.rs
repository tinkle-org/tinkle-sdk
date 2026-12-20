use super::*;
use crate::chats::{ChatActivityAction, ChatKind};
use crate::ChatId;
use p::room_query_target::Room;
use prost_types::{Any, Timestamp};
use std::time::SystemTime;
use tinkle_sdk_schema::methods::messagesservice::GET_ROOM_ONLINE_COUNT;
use tinkle_sdk_storage::{ChatRow, DialogRow};

fn typing(root: Option<i64>) -> p::TypingChanged {
    p::TypingChanged {
        target: target(DM),
        actor_id: 7,
        action: p::TypingAction::RecordAudio as i32,
        expires_at: Some((SystemTime::now() + Duration::from_secs(5)).into()),
        thread_root_id: root,
    }
}

fn online(room: Room, count: i32) -> p::RoomOnlineCountChanged {
    p::RoomOnlineCountChanged {
        target: Some(p::RoomQueryTarget { room: Some(room) }),
        sample: Some(p::RoomOnlineCountSample {
            count,
            sampled_at: Some((SystemTime::now() - Duration::from_secs(1)).into()),
        }),
    }
}

fn seed_room(f: &Fixture, id: i64, kind: p::ChatType) {
    let dialog = p::Dialog {
        target: target(&format!("target:room:{id}")),
        top_message: 1,
        ..Default::default()
    };
    let row = DialogRow {
        peer_kind: "room".into(),
        peer_id: id,
        top_message: 1,
        unread_count: 0,
        read_inbox_max_id: 0,
        read_outbox_max_id: 0,
        pinned: false,
        proto: dialog.encode_to_vec(),
        origin_stream: String::new(),
        read_state_pending: false,
    };
    f.db.upsert_dialog(USER, &row).unwrap();
    let room = ChatRow {
        chat_id: id,
        proto: p::Chat {
            chat_id: id,
            chat_type: kind as i32,
            ..Default::default()
        }
        .encode_to_vec(),
    };
    f.db.upsert_chat(USER, &room).unwrap();
}

fn payload(name: &str, value: impl Message) -> Vec<u8> {
    let type_url = if name == "Update" {
        tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.to_owned()
    } else {
        format!("type.googleapis.com/tinkle.v1.{name}")
    };
    Any {
        type_url,
        value: value.encode_to_vec(),
    }
    .encode_to_vec()
}

async fn notify(f: &Fixture, name: &str, value: impl Message) {
    f.host.host.notify(payload(name, value)).await.unwrap();
}

async fn live(f: &Fixture, change: Change) {
    let update = p::Update {
        change: Some(change),
    };
    notify(f, "Update", update).await;
}

#[tokio::test]
async fn busy_cache_binds_activity_but_never_discloses_the_handshake_backlog() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = support::config(listener.local_addr().unwrap());
    config.connection.notification_capacity = 4;
    let client = Client::new_sqlite(config, Fixture::returning(), f.db.clone());
    client.set_principal_user_id(42).await;

    f.sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    let db = f.db.clone();
    let pass = f.pass.clone();
    let writer = tokio::task::spawn_blocking(move || pass.begin(&db));
    timeout(PAGE_TIME, async {
        while f.db.try_capture_live_message_scope(USER).unwrap().is_some() {
            tokio::task::yield_now().await;
        }
        let connect = client.connect();
        tokio::pin!(connect);
        let host = tokio::select! {
            result = &mut connect => panic!("installed before cache binding: {result:?}"),
            host = crate::session_review_tests::accept_returning(&listener) => host,
        };
        let notify = |bytes| host.host.notify(bytes);
        let count = |n| payload("RoomOnlineCountChanged", online(Room::ChatId(7), n));
        notify(payload("TypingChanged", typing(None)))
            .await
            .unwrap();
        notify(count(1)).await.unwrap();
        notify(payload("ChatRemoved", p::ChatRemoved { chat_id: 8 }))
            .await
            .unwrap();
        f.sql.execute_batch("ROLLBACK").unwrap();
        writer.await.unwrap().unwrap();
        connect.await.unwrap();

        let dm = client.chat(ChatId::User(7)).unwrap();
        let room = client.chat(ChatId::Room(7)).unwrap();
        let denied = client.chat(ChatId::Room(8)).unwrap();
        let actors = dm.observe_activity().await.unwrap();
        let counts = room.observe_online_count().await.unwrap();
        // The withdrawal must still be processed, and fences both earlier frames.
        while denied.observe_activity().await.is_ok() {}
        assert!(actors.next().await.unwrap().unwrap().activities.is_empty());
        assert!(counts.next().await.unwrap().unwrap().sample.is_none());

        client.account().get_sessions().await.unwrap();
        // Cross the bounded backlog with ordered, independently observable negatives.
        for chat_id in 10..=14 {
            let chat = client.chat(ChatId::Room(chat_id)).unwrap();
            let watch = chat.observe_activity().await.unwrap();
            notify(payload("ChatRemoved", p::ChatRemoved { chat_id }))
                .await
                .unwrap();
            while watch.next().await.unwrap().is_some() {}
        }
        notify(payload("TypingChanged", typing(None)))
            .await
            .unwrap();
        notify(count(2)).await.unwrap();
        while actors.next().await.unwrap().unwrap().activities.is_empty() {}
        loop {
            if let Some(sample) = counts.next().await.unwrap().unwrap().sample {
                assert_eq!(sample.count, 2);
                break;
            }
        }
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn unrelated_commit_replaces_equal_disclosures_but_not_withdrawn_access() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let dm = f.client.chat(ChatId::User(7)).unwrap();
    let room = f.client.chat(ChatId::Room(7)).unwrap();
    let actors = dm.thread(ROOT).unwrap().observe_activity().await.unwrap();
    let counts = room.observe_online_count().await.unwrap();
    timeout(PAGE_TIME, async {
        actors.next().await.unwrap().unwrap();
        counts.next().await.unwrap().unwrap();
        live(&f, Change::TypingChanged(typing(Some(ROOT)))).await;
        let held = actors.next().await.unwrap().unwrap();
        let hint = online(Room::ChatId(7), 0);
        live(&f, Change::RoomOnlineCountChanged(hint)).await;
        let zero = counts.next().await.unwrap().unwrap();
        assert_eq!(held.activities.len(), 1);
        assert_eq!(zero.sample.as_ref().unwrap().count, 0);
        let waiting = actors.next();
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(actors.is_current(&held));
        assert!(counts.is_current(&zero));
        seed_room(&f, 8, p::ChatType::Channel);
        assert!(!actors.is_current(&held));
        assert!(!counts.is_current(&zero));
        let renewed = waiting.await.unwrap().unwrap();
        let sample = counts.next().await.unwrap().unwrap();
        assert_eq!(renewed, held);
        assert_eq!(sample, zero);
        assert!(actors.is_current(&renewed));
        assert!(counts.is_current(&sample));
        assert!(timeout(Duration::from_millis(50), counts.next())
            .await
            .is_err());

        let scope = f.db.capture_message_scope(USER, DM).unwrap();
        let mut ops = tinkle_sdk_storage::CacheOps::default();
        ops.remove_messages.push((DM.into(), ROOT));
        f.db.apply_journal_page_with_scope(USER, DM, &ops, 7, &scope)
            .unwrap();
        seed_room(&f, 7, p::ChatType::Channel);
        assert!(!actors.is_current(&renewed));
        assert!(!counts.is_current(&sample));
        assert!(actors.next().await.unwrap().is_none());
        assert!(counts.next().await.unwrap().is_none());
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn chat_thread_expiry_cancel_and_observer_lifetimes() {
    let f = Fixture::new().await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let thread = chat.thread(ROOT).unwrap();
    let main = chat.observe_activity().await.unwrap();
    let other = chat.observe_activity().await.unwrap();
    let replies = thread.observe_activity().await.unwrap();
    assert!(chat.observe_online_count().await.is_err());
    assert!(main.next().await.unwrap().unwrap().activities.is_empty());
    assert!(replies.next().await.unwrap().unwrap().activities.is_empty());
    timeout(PAGE_TIME, async {
        for invalid in [
            p::TypingChanged {
                actor_id: 8,
                ..typing(None)
            },
            p::TypingChanged {
                action: 99,
                ..typing(None)
            },
            typing(Some(0)),
            p::TypingChanged {
                expires_at: Some(Timestamp::default()),
                ..typing(None)
            },
            p::TypingChanged {
                expires_at: Some((SystemTime::now() + Duration::from_secs(300)).into()),
                ..typing(None)
            },
            p::TypingChanged {
                target: target(ROOM),
                ..typing(None)
            },
        ] {
            notify(&f, "TypingChanged", invalid).await;
        }
        let hint = typing(Some(ROOT));
        live(&f, Change::TypingChanged(hint)).await;
        let row = replies.next().await.unwrap().unwrap();
        assert_eq!(
            (row.owner, row.target_key.as_str(), row.thread_root_id),
            (42, DM, Some(ROOT))
        );
        assert_eq!(row.activities.len(), 1);
        assert_eq!(row.activities[0].actor_id, 7);
        assert_eq!(row.activities[0].action, ChatActivityAction::RecordAudio);
        assert!(replies.is_current(&row));
        assert!(!main.is_current(&row));
        let held = row;
        assert!(timeout(Duration::from_millis(40), main.next())
            .await
            .is_err());
        let deadline = SystemTime::now() + Duration::from_millis(550);
        let short = p::TypingChanged {
            expires_at: Some(deadline.into()),
            ..typing(None)
        };
        notify(&f, "TypingChanged", short).await;
        let row = main.next().await.unwrap().unwrap();
        assert_eq!(
            row.activities[0].expires_at_nanos,
            Timestamp::from(deadline).nanos
        );
        assert_eq!(row, other.next().await.unwrap().unwrap());
        assert!(main.is_current(&row));
        let mut wrong = row.clone();
        wrong.owner += 1;
        assert!(!main.is_current(&wrong));
        let pending = other.next();
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        assert!(other.is_current(&row));
        assert!(other.next().await.is_err());
        other.stop();
        other.stop();
        assert!(!other.is_current(&row));
        assert!(pending.await.unwrap().is_none());
        let cancel = p::TypingChanged {
            action: p::TypingAction::Cancel as i32,
            ..hint
        };
        notify(&f, "TypingChanged", cancel).await;
        assert!(replies.next().await.unwrap().unwrap().activities.is_empty());
        assert!(!replies.is_current(&held));
        notify(&f, "TypingChanged", hint).await;
        assert!(main.next().await.unwrap().unwrap().activities.is_empty());
        assert!(SystemTime::now() >= deadline);
        assert!(!main.is_current(&row));
        assert!(timeout(Duration::from_millis(40), replies.next())
            .await
            .is_err());
    })
    .await
    .unwrap();
    f.checkpoint(b"cut").await;
    f.close().await;
    assert!(main.next().await.unwrap().is_none());
}

#[tokio::test]
async fn samples_are_scoped_ordered_and_withheld_without_fetching() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let counts = chat.observe_online_count().await.unwrap();
    let initial = counts.next().await.unwrap().unwrap();
    assert_eq!(
        (initial.owner, initial.target_key.as_str(), initial.kind),
        (42, ROOM, ChatKind::Group)
    );
    assert!(initial.sample.is_none());
    timeout(PAGE_TIME, async {
        let mut hint = online(Room::ChatId(7), 0);
        notify(&f, "RoomOnlineCountChanged", hint).await;
        let held = counts.next().await.unwrap().unwrap();
        assert!(counts.is_current(&held));
        assert!(!counts.is_current(&initial));
        let mut wrong = held.clone();
        wrong.kind = ChatKind::Channel;
        assert!(!counts.is_current(&wrong));
        let zero = held.sample.as_ref().unwrap();
        assert_eq!(zero.count, 0);
        assert_eq!(
            zero.sampled_at_nanos,
            hint.sample.unwrap().sampled_at.unwrap().nanos
        );
        hint.sample.as_mut().unwrap().count = 42;
        for bad in [
            hint,
            online(Room::ChannelId(7), 4),
            online(Room::ChatId(8), 2),
            online(Room::ChatId(7), -1),
        ] {
            live(&f, Change::RoomOnlineCountChanged(bad)).await;
        }
        for delta in [-120, -5, 600] {
            let mut bad = hint;
            let sample = bad.sample.as_mut().unwrap();
            sample.sampled_at.as_mut().unwrap().seconds += delta;
            live(&f, Change::RoomOnlineCountChanged(bad)).await;
        }
        assert!(timeout(Duration::from_millis(75), counts.next())
            .await
            .is_err());
        let withheld = p::RoomOnlineCountChanged {
            sample: None,
            ..hint
        };
        live(&f, Change::RoomOnlineCountChanged(withheld)).await;
        assert_eq!(counts.next().await.unwrap().unwrap(), initial);
        assert!(!counts.is_current(&held));
        live(&f, Change::RoomOnlineCountChanged(hint)).await;
        assert!(timeout(Duration::from_millis(75), counts.next())
            .await
            .is_err());
        let typing = chat.observe_activity().await.unwrap();
        live(&f, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })).await;
        assert!(counts.next().await.unwrap().is_none());
        assert!(typing.next().await.unwrap().is_none());
        assert!(chat.observe_online_count().await.is_err());
    })
    .await
    .unwrap();
    f.checkpoint(b"cut").await;
    f.close().await;
}

async fn next_sample(calls: &mut Calls) -> (RpcRequest, oneshot::Sender<Vec<u8>>) {
    use tinkle_sdk_schema::methods::{helpservice, messagesservice};
    loop {
        let (req, tx) = calls.recv().await.unwrap();
        match req.method.as_str() {
            GET_ROOM_ONLINE_COUNT => return (req, tx),
            helpservice::GET_CONFIG
            | helpservice::GET_APP_CONFIG
            | messagesservice::GET_DIALOGS => {
                tx.send(vec![]).unwrap();
            }
            method => panic!("unexpected {method}"),
        }
    }
}

async fn assert_no_more_samples(f: &mut Fixture) {
    assert!(
        timeout(Duration::from_millis(150), next_sample(&mut f.calls))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cancellation_and_sample_floors_survive_privacy_and_reconciliation() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let activity = chat.observe_activity().await.unwrap();
    let counts = chat.observe_online_count().await.unwrap();
    let actor = p::TypingChanged {
        target: target(ROOM),
        ..typing(None)
    };
    let sample = online(Room::ChatId(7), 4);
    timeout(PAGE_TIME, async {
        activity.next().await.unwrap().unwrap();
        counts.next().await.unwrap().unwrap();
        live(&f, Change::TypingChanged(actor)).await;
        live(&f, Change::RoomOnlineCountChanged(sample)).await;
        let held = activity.next().await.unwrap().unwrap();
        let count = counts.next().await.unwrap().unwrap();
        assert!(activity.is_current(&held));
        assert!(counts.is_current(&count));
        let cancel = p::TypingChanged {
            action: p::TypingAction::Cancel as i32,
            ..actor
        };
        live(&f, Change::TypingChanged(cancel)).await;
        let cleared = activity.next().await.unwrap().unwrap();
        assert!(cleared.activities.is_empty());
        notify(&f, "PrivacyChanged", p::PrivacyChanged { kind: 1 }).await;
        assert!(counts.next().await.unwrap().unwrap().sample.is_none());
        for reset in [false, true] {
            if reset {
                notify(&f, "ReconciliationRequired", p::ReconciliationRequired {}).await;
            }
            live(&f, Change::TypingChanged(actor)).await;
            live(&f, Change::RoomOnlineCountChanged(sample)).await;
            // A later actor on the same socket is a barrier for both replays.
            let fresh = p::TypingChanged {
                actor_id: if reset { 10 } else { 9 },
                ..actor
            };
            live(&f, Change::TypingChanged(fresh)).await;
            loop {
                let row = activity.next().await.unwrap().unwrap();
                assert!(!row.activities.iter().any(|a| a.actor_id == actor.actor_id));
                if row.activities.iter().any(|a| a.actor_id == fresh.actor_id) {
                    break;
                }
            }
            let observer = chat.observe_online_count().await.unwrap();
            assert!(observer.next().await.unwrap().unwrap().sample.is_none());
            assert!(!activity.is_current(&held));
            assert!(!counts.is_current(&count));
        }
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn another_members_rights_invalidate_only_that_room_and_allow_new_disclosures() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let activity = chat.observe_activity().await.unwrap();
    let counts = chat.observe_online_count().await.unwrap();
    let direct = f.client.chat(ChatId::User(7)).unwrap();
    let dm = direct.observe_activity().await.unwrap();
    let hints = [
        Change::ChatMembersChanged(p::ChatMembersChanged {
            chat_id: 7,
            user_ids: vec![9],
        }),
        Change::ChatMemberPermissionsChanged(p::ChatMemberPermissionsChanged {
            chat_id: 7,
            user_id: 9,
        }),
    ];
    timeout(PAGE_TIME, async {
        dm.next().await.unwrap().unwrap();
        live(&f, Change::TypingChanged(typing(None))).await;
        let direct = dm.next().await.unwrap().unwrap();
        activity.next().await.unwrap().unwrap();
        counts.next().await.unwrap().unwrap();
        for hint in hints {
            let actor = p::TypingChanged {
                target: target(ROOM),
                ..typing(None)
            };
            live(&f, Change::TypingChanged(actor)).await;
            let held = activity.next().await.unwrap().unwrap();
            assert_eq!(held.activities.len(), 1);
            let sample = online(Room::ChatId(7), 0);
            live(&f, Change::RoomOnlineCountChanged(sample)).await;
            let count = counts.next().await.unwrap().unwrap();
            assert_eq!(count.sample.as_ref().unwrap().count, 0);
            live(&f, hint).await;
            // Validate before pulling the cleared state on the original handles.
            let witness = chat.observe_activity().await.unwrap();
            while !witness.next().await.unwrap().unwrap().activities.is_empty() {}
            assert!(!activity.is_current(&held));
            assert!(!counts.is_current(&count));
            assert!(dm.is_current(&direct));
            let cleared = activity.next().await.unwrap().unwrap();
            assert!(cleared.activities.is_empty());
            assert!(counts.next().await.unwrap().unwrap().sample.is_none());
        }
        live(&f, Change::ChatRemoved(p::ChatRemoved { chat_id: 7 })).await;
        assert!(activity.next().await.unwrap().is_none());
        assert!(counts.next().await.unwrap().is_none());
        assert!(chat.observe_activity().await.is_err());
        assert!(dm.is_current(&direct));
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn held_disclosures_expire_without_another_pull() {
    let f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let actors = chat.observe_activity().await.unwrap();
    let counts = chat.observe_online_count().await.unwrap();
    actors.next().await.unwrap().unwrap();
    counts.next().await.unwrap().unwrap();
    timeout(PAGE_TIME, async {
        let deadline = SystemTime::now() + Duration::from_secs(1);
        let actor = p::TypingChanged {
            target: target(ROOM),
            expires_at: Some(deadline.into()),
            ..typing(None)
        };
        let mut sample = online(Room::ChatId(7), 3);
        sample.sample.as_mut().unwrap().sampled_at =
            Some((deadline - Duration::from_secs(60)).into());
        live(&f, Change::TypingChanged(actor)).await;
        let held = actors.next().await.unwrap().unwrap();
        live(&f, Change::RoomOnlineCountChanged(sample)).await;
        let count = counts.next().await.unwrap().unwrap();
        assert!(actors.is_current(&held));
        assert!(counts.is_current(&count));
        sleep(Duration::from_secs(1)).await;
        assert!(!actors.is_current(&held));
        assert!(!counts.is_current(&count));
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn foreground_sampling_yields_after_one_page_without_observers() {
    let mut f = Fixture::new().await;
    for id in 1..=9 {
        seed_room(&f, id, p::ChatType::Group);
    }
    f.client.start_foreground_sync().await.unwrap();
    timeout(PAGE_TIME, async {
        for id in 1..=8 {
            let (req, reply) = next_sample(&mut f.calls).await;
            let request = p::GetRoomOnlineCountRequest::decode(&*req.payload).unwrap();
            assert_eq!(request.target.unwrap().room, Some(Room::ChatId(id)));
            reply.send(vec![]).unwrap();
        }
        // Longer than the inter-request delay: a ninth room must wait for the next turn.
        let ninth = timeout(Duration::from_millis(650), next_sample(&mut f.calls)).await;
        assert!(ninth.is_err());
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn supervised_sampling_precedes_observation_and_cannot_overwrite_a_live_sample() {
    let mut f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Channel);
    seed_room(&f, 8, p::ChatType::Group);
    f.client.start(vec![]).await.unwrap();
    assert!(timeout(Duration::from_millis(250), f.calls.recv())
        .await
        .is_err());
    f.client.start_foreground_sync().await.unwrap();
    let (req, tx) = timeout(PAGE_TIME, next_sample(&mut f.calls)).await.unwrap();
    assert_eq!(req.method, GET_ROOM_ONLINE_COUNT);
    let hint = online(Room::ChannelId(7), 8);
    let request = p::GetRoomOnlineCountRequest::decode(&*req.payload).unwrap();
    assert_eq!(request.target, hint.target);
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let counts = chat.observe_online_count().await.unwrap();
    let initial = counts.next().await.unwrap().unwrap();
    assert!(initial.sample.is_none());
    // A cache commit can reissue the unknown snapshot before the live hint arrives.
    seed_room(&f, 9, p::ChatType::Group);
    live(&f, Change::RoomOnlineCountChanged(hint)).await;
    let row = timeout(PAGE_TIME, async {
        loop {
            let row = counts.next().await.unwrap().unwrap();
            if row.sample.is_some() {
                break row;
            }
            assert_eq!(row, initial);
        }
    })
    .await
    .unwrap();
    assert_eq!(row.kind, ChatKind::Channel);
    assert_eq!(row.sample.as_ref().unwrap().count, 8);
    tx.send(vec![]).unwrap();
    // Sampling is serial: the next request proves the delayed reply was processed.
    let (next, reply) = timeout(PAGE_TIME, next_sample(&mut f.calls)).await.unwrap();
    let request = p::GetRoomOnlineCountRequest::decode(&*next.payload).unwrap();
    assert_eq!(request.target.unwrap().room, Some(Room::ChatId(8)));
    let witness = chat.observe_online_count().await.unwrap();
    assert_eq!(witness.next().await.unwrap().unwrap(), row);
    reply.send(vec![]).unwrap();
    counts.stop();
    assert!(!counts.is_current(&row));
    assert!(counts.next().await.unwrap().is_none());
    assert_no_more_samples(&mut f).await;
    f.close().await;
}

#[tokio::test]
async fn sampled_zero_expires_at_observation_time_and_invalid_replies_are_ignored() {
    let mut f = Fixture::new().await;
    for id in 7..=9 {
        seed_room(&f, id, p::ChatType::Group);
    }
    f.client.start_foreground_sync().await.unwrap();
    timeout(PAGE_TIME, async {
        for id in 7..=9 {
            let (req, tx) = next_sample(&mut f.calls).await;
            assert_eq!(req.method, GET_ROOM_ONLINE_COUNT);
            let request = p::GetRoomOnlineCountRequest::decode(&*req.payload).unwrap();
            assert_eq!(request.target.unwrap().room, Some(Room::ChatId(id)));
            let result = match id {
                7 => vec![0xff],
                8 => vec![],
                _ => p::GetRoomOnlineCountResponse {
                    sample: Some(p::RoomOnlineCountSample {
                        count: 0,
                        sampled_at: Some((SystemTime::now() - Duration::from_secs(59)).into()),
                    }),
                }
                .encode_to_vec(),
            };
            tx.send(result).unwrap();
        }
        let chat = f.client.chat(ChatId::Room(9)).unwrap();
        let counts = chat.observe_online_count().await.unwrap();
        let held = loop {
            let row = counts.next().await.unwrap().unwrap();
            if let Some(sample) = &row.sample {
                assert_eq!(sample.count, 0);
                break row;
            }
        };
        assert!(counts.next().await.unwrap().unwrap().sample.is_none());
        assert!(!counts.is_current(&held));
        for id in 7..=8 {
            let chat = f.client.chat(ChatId::Room(id)).unwrap();
            let counts = chat.observe_online_count().await.unwrap();
            assert!(counts.next().await.unwrap().unwrap().sample.is_none());
        }
    })
    .await
    .unwrap();
    assert_no_more_samples(&mut f).await;
    f.close().await;
}

#[tokio::test]
async fn recipient_rejects_both_live_cases_and_restart_has_no_activity() {
    let mut f = Fixture::new().await;
    seed_room(&f, 7, p::ChatType::Group);
    let dm = f.client.chat(ChatId::User(7)).unwrap();
    let room = f.client.chat(ChatId::Room(7)).unwrap();
    let main = dm.observe_activity().await.unwrap();
    let count = room.observe_online_count().await.unwrap();
    let changes = [
        Change::TypingChanged(typing(None)),
        Change::RoomOnlineCountChanged(online(Room::ChatId(7), 3)),
    ];
    for change in &changes {
        assert!(f.step(vec![change.clone()], async |_| {}).await.is_err());
        f.checkpoint(b"cut").await;
    }
    assert!(main.next().await.unwrap().unwrap().activities.is_empty());
    assert!(count.next().await.unwrap().unwrap().sample.is_none());
    for change in changes {
        live(&f, change).await;
    }
    timeout(PAGE_TIME, async {
        while main.next().await.unwrap().unwrap().activities.is_empty() {}
        while count.next().await.unwrap().unwrap().sample.is_none() {}
    })
    .await
    .unwrap();
    let dir = f.close().await;
    assert!(count.next().await.unwrap().is_none());
    assert!(main.next().await.unwrap().is_none());
    let f = Fixture::open(dir, 42).await;
    f.checkpoint(b"cut").await;
    let chat = f.client.chat(ChatId::User(7)).unwrap();
    let main = chat.observe_activity().await.unwrap();
    assert!(main.next().await.unwrap().unwrap().activities.is_empty());
    let chat = f.client.chat(ChatId::Room(7)).unwrap();
    let count = chat.observe_online_count().await.unwrap();
    assert!(count.next().await.unwrap().unwrap().sample.is_none());
    f.close().await;
}
