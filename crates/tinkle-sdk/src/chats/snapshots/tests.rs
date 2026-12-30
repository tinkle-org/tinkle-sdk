use super::*;
use crate::{
    cache_projector::project_messages_to_ops, session_review_tests::support, Enrollment,
    TrustSource,
};
use std::{sync::Arc, time::Duration};
use tinkle_sdk_storage::{CacheOps, ChatRow, DialogRow, OutgoingJob, UserRow};
use tokio::sync::Notify;

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const DM: &str = "target:user:7";

mod revisions;

#[tokio::test]
async fn chat_references_are_local_and_cannot_follow_readmission() {
    use crate::ChatId;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    assert!(c.chat(ChatId::Room(-1)).is_err());
    assert!(c.chat(ChatId::User(0)).is_err());
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(chat.thread(0).is_err());
    let thread = chat.thread(i64::MAX).unwrap();
    assert!(chat.local_messages(201).await.is_err());
    put(&db, &[message(1)]);
    db.upsert_dialog(OWNER, &dialog("room", i64::MAX)).unwrap();
    let chats = c.local_chats(1).await.unwrap();
    let history = chat.local_messages(1).await.unwrap();
    assert_eq!(history.revision, chats.revision);
    assert_eq!(history.messages[0].message_id, i64::MAX);
    assert_eq!(chats.chats[0].preview.as_ref().unwrap().text, "message 1");
    let dm = c.chat(ChatId::User(7)).unwrap();
    assert!(dm.local_messages(1).await.unwrap().messages.is_empty());
    assert!(c.tracked_targets().await.is_empty());
    assert!(!c.is_connected().await);
    c.set_principal_user_id(43).await;
    c.set_principal_user_id(42).await;
    assert!(chat.local_messages(1).await.is_err());
    assert!(chat.thread(1).is_err());
    assert!(thread.local_messages(None, 1).await.is_err());
    assert!(matches!(
        thread.load_messages(None, 1).await,
        Err(crate::thread_messages::ThreadReadError::ScopeChanged)
    ));
    let current = c.chat(ChatId::Room(7)).unwrap();
    assert!(current.local_messages(1).await.is_ok());
    drop(c);
    assert!(current.local_messages(1).await.is_err());
}

tokio::task_local! { pub(in crate::chats) static HOLD: (Arc<Notify>, Arc<Notify>); }

pub(in crate::chats) async fn after_selection() {
    if let Ok((selected, resume)) = HOLD.try_with(Clone::clone) {
        selected.notify_one();
        resume.notified().await;
    }
}

fn returning() -> TrustSource {
    let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    TrustSource::Returning {
        trust: support::trust(),
        enrollment,
    }
}

async fn client(db: Arc<Storage>) -> Client {
    let client = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        returning(),
        db,
    );
    client.set_principal_user_id(42).await;
    client
}

fn message(seq: i64) -> p::Message {
    p::Message {
        message_id: i64::MAX - seq + 1,
        target: Some(canonical(ROOM).unwrap()),
        from_id: 7,
        accept_seq: Some(seq),
        message: format!("message {seq}"),
        ..Default::default()
    }
}

fn put(db: &Storage, messages: &[p::Message]) {
    let ops = project_messages_to_ops(ROOM, messages, &Default::default()).unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &ops, 50, 0)
        .unwrap();
}

fn dialog(kind: &str, top: i64) -> DialogRow {
    let d = p::Dialog {
        target: Some(canonical(if kind == "user" { DM } else { ROOM }).unwrap()),
        pinned: kind == "user",
        top_message: top,
        unread_count: 4,
        read_inbox_max_id: 3,
        read_outbox_max_id: (kind == "user").then_some(0),
        space_id: i64::MAX,
        unread_mention_count: Some(0),
        notification_settings: Some(p::NotificationSetting {
            enabled: Some(false),
            ..Default::default()
        }),
        draft: Some(p::DraftMessage {
            message: "private draft".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    DialogRow {
        peer_kind: kind.into(),
        peer_id: 7,
        top_message: top,
        unread_count: d.unread_count,
        read_inbox_max_id: d.read_inbox_max_id,
        read_outbox_max_id: 0,
        pinned: d.pinned,
        read_state_pending: true,
        origin_stream: String::new(),
        proto: d.encode_to_vec(),
    }
}

fn sender(name: &str) -> UserRow {
    UserRow {
        user_id: 7,
        proto: p::User {
            user_type: Some(p::user::UserType::Data(p::user::UserData {
                id: 7,
                name: Some(name.into()),
                ..Default::default()
            })),
        }
        .encode_to_vec(),
    }
}

fn room(title: &str) -> ChatRow {
    ChatRow {
        chat_id: 7,
        proto: p::Chat {
            chat_id: 7,
            title: title.into(),
            chat_type: p::ChatType::Group as i32,
            participants_count: 17,
            ..Default::default()
        }
        .encode_to_vec(),
    }
}

#[tokio::test]
async fn offline_snapshots_join_only_exact_visible_heads_and_preserve_order() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(
        support::config(listener.local_addr().unwrap()),
        returning(),
        db.clone(),
    );
    c.set_principal_user_id(42).await;
    let empty = c.chat_list_snapshot(42, 100).await.unwrap();
    assert!(empty.chats.is_empty() && empty.outbox.is_empty());
    assert!(c
        .chat_history_snapshot(42, ROOM.into(), 200)
        .await
        .unwrap()
        .messages
        .is_empty());
    let mut messages: Vec<_> = (1..=19).map(message).collect();
    messages[0].media = Some(p::Media {
        media: Some(p::media::Media::Photo(p::Photo {
            file_id: 77,
            ..Default::default()
        })),
    });
    messages[0].date = Some(prost_types::Timestamp {
        seconds: 123,
        nanos: 456,
    });
    messages[0].body_revision = Some(i64::MAX);
    put(&db, &messages);
    db.upsert_dialog(OWNER, &dialog("room", i64::MAX)).unwrap();
    db.upsert_dialog(OWNER, &dialog("chat", 9)).unwrap();
    db.upsert_dialog(OWNER, &dialog("user", i64::MAX)).unwrap();
    db.upsert_chat(OWNER, &room("Room")).unwrap();
    db.upsert_user(OWNER, &sender("Alice")).unwrap();
    let list = c.chat_list_snapshot(42, 100).await.unwrap();
    assert!(list.revision > empty.revision);
    assert_eq!(list.chats.len(), 2);
    let dm = &list.chats[0];
    assert_eq!(
        (
            dm.target_key.as_str(),
            dm.title.as_str(),
            dm.read_outbox_max_id
        ),
        (DM, "Alice", Some(0))
    );
    assert!(dm.pinned && dm.preview.is_none());
    let room = &list.chats[1];
    assert_eq!(
        (room.kind, room.title.as_str(), room.member_count),
        (ChatKind::Group, "Room", Some(17))
    );
    assert!(room.muted && room.read_state_pending);
    assert_eq!(
        (
            room.space_id,
            room.unread_mention_count,
            room.unread_reaction_count,
            room.read_outbox_max_id
        ),
        (i64::MAX, Some(0), None, None)
    );
    let preview = room.preview.as_ref().unwrap();
    assert_eq!(
        (
            preview.kind,
            preview.file_id,
            preview.text.as_str(),
            preview.sender_name.as_str()
        ),
        (ChatMessageKind::Photo, Some(77), "message 1", "Alice")
    );
    assert_eq!(
        (
            preview.message_id,
            preview.body_revision,
            preview.date_seconds,
            preview.date_nanos
        ),
        (i64::MAX, Some(i64::MAX), Some(123), 456)
    );
    let history = c.chat_history_snapshot(42, ROOM.into(), 17).await.unwrap();
    assert_eq!(history.revision, list.revision);
    assert!(history.messages.iter().map(|m| m.accept_seq).eq(3..=19));
    db.confirm_dialog_absences(
        OWNER,
        &[("room".into(), 7)],
        &db.capture_dialog_scope(OWNER).unwrap(),
    )
    .unwrap();
    assert_eq!(c.chat_list_snapshot(42, 2).await.unwrap().chats.len(), 1);
    assert_eq!(
        c.chat_history_snapshot(42, ROOM.into(), 1)
            .await
            .unwrap()
            .messages[0]
            .accept_seq,
        19
    );
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(50));
    assert!(matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
}

#[tokio::test]
async fn withheld_rows_consume_the_window_and_never_supply_fallback_captions() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let mut rows: Vec<_> = (1..=7).map(message).collect();
    rows[0].accept_seq = None;
    rows[1].media = Some(p::Media::default());
    rows[2].media = Some(p::Media {
        media: Some(p::media::Media::Poll(p::Poll {
            question: "Which?".into(),
            ..Default::default()
        })),
    });
    rows[3].entities.push(p::Entity::default());
    rows[4].scheduled_state = p::MessageScheduledState::Pending as i32;
    rows[5].scheduled_state = 100;
    rows[6].ttl_period = 1;
    put(&db, &rows);
    for m in [&rows[0], &rows[4], &rows[5], &rows[6]] {
        db.upsert_dialog(OWNER, &dialog("room", m.message_id))
            .unwrap();
        assert!(c.chat_list_snapshot(42, 1).await.unwrap().chats[0]
            .preview
            .is_none());
    }
    assert!(c
        .chat_history_snapshot(42, ROOM.into(), 3)
        .await
        .unwrap()
        .messages
        .is_empty());
    let page = c.chat_history_snapshot(42, ROOM.into(), 200).await.unwrap();
    assert_eq!(page.messages.len(), 3);
    assert_eq!(page.messages[0].kind, ChatMessageKind::Unknown);
    assert!(page.messages[0].text.is_empty() && page.messages[2].text.is_empty());
    assert_eq!(
        (page.messages[1].kind, page.messages[1].text.as_str()),
        (ChatMessageKind::Poll, "Which?")
    );
    let snapshot = c
        .chat(crate::ChatId::Room(7))
        .unwrap()
        .local_message_page(None, 10)
        .await
        .unwrap();
    assert_eq!(snapshot.revision, page.revision);
    assert!(snapshot
        .messages
        .iter()
        .map(|m| (m.message_id, &m.text, m.file_id))
        .eq(page
            .messages
            .iter()
            .map(|m| (m.message_id, &m.text, m.file_id))));
    db.upsert_dialog(OWNER, &dialog("room", rows[6].message_id))
        .unwrap();
    let snapshot = c.local_chat_page(None, None, 1).await.unwrap();
    assert_eq!(snapshot.chats.len(), 1);
    assert!(snapshot.chats[0].preview.is_none());
}

fn media_job() -> OutgoingJob {
    OutgoingJob {
        job_id: "z".into(),
        source: support::trust().outbox_namespace(),
        target_key: ROOM.into(),
        method: rpc::SEND_MEDIA.into(),
        payload: vec![0xff],
        state: OutgoingState::Prepared,
        revision: 0,
        response: vec![],
        last_outcome: None,
        cache_generation: 0,
        cache_incarnation: 0,
    }
}

#[tokio::test]
async fn outbox_is_scoped_before_limit_and_revisions_track_only_committed_changes() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let job = media_job();
    db.insert_outgoing("user:43", &job).unwrap();
    db.insert_outgoing(
        OWNER,
        &OutgoingJob {
            source: "b".repeat(64),
            ..job.clone()
        },
    )
    .unwrap();
    db.insert_outgoing(
        OWNER,
        &OutgoingJob {
            job_id: "a".into(),
            method: "/tinkle.v1.AccountService/SetProfilePhoto".into(),
            state: OutgoingState::ActionPrepared,
            ..job.clone()
        },
    )
    .unwrap();
    db.insert_outgoing(
        OWNER,
        &OutgoingJob {
            job_id: "b".into(),
            target_key: DM.into(),
            method: rpc::SEND_MESSAGE.into(),
            ..job.clone()
        },
    )
    .unwrap();
    db.insert_outgoing(OWNER, &job).unwrap();
    let list = c.chat_list_snapshot(42, 2).await.unwrap();
    assert_eq!(list.outbox.len(), 2);
    assert_eq!(list.outbox[0].operation, ChatOperation::SendMessage);
    let read = || c.chat_history_snapshot(42, ROOM.into(), 1);
    let first = read().await.unwrap();
    assert_eq!(first.revision, list.revision);
    let entry = &first.outbox[0];
    assert_eq!(
        (entry.operation_id.as_str(), entry.operation, entry.revision),
        ("z", ChatOperation::SendMedia, 0)
    );
    assert!(db
        .transition_outgoing(OWNER, &job, OutgoingState::Dispatching, &[])
        .unwrap());
    let next = read().await.unwrap();
    assert!(next.revision > first.revision);
    assert_eq!(
        (next.outbox[0].state, next.outbox[0].revision),
        (OutgoingState::Dispatching, 1)
    );
    db.mark_rebuild(OWNER, ROOM).unwrap();
    assert!(read().await.unwrap().outbox.is_empty());
}

#[tokio::test]
async fn byte_budget_includes_withheld_bodies_across_candidate_batches() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let mut rows: Vec<_> = (1..=17).map(message).collect();
    for m in &mut rows {
        m.ttl_period = 1;
        m.message = "x".repeat(125_000);
    }
    let total = rows.iter().map(Message::encoded_len).sum::<usize>();
    rows[0]
        .message
        .truncate(125_000 - (total - 2 * 1024 * 1024));
    assert_eq!(
        rows.iter().map(Message::encoded_len).sum::<usize>(),
        2 * 1024 * 1024
    );
    put(&db, &rows);
    let read = || c.chat_history_snapshot(42, ROOM.into(), 17);
    assert!(read().await.unwrap().messages.is_empty());
    let mut extra = message(18);
    extra.ttl_period = 1;
    extra.message = "x".repeat(rows[0].message.len() + 1);
    assert_eq!(extra.encoded_len(), rows[0].encoded_len() + 1);
    put(&db, &[extra]);
    assert!(read().await.is_err());
}

#[tokio::test]
async fn rejects_invalid_scope_limits_and_mismatched_cached_identity() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    for key in ["target:room:07", "target:user:0", "target:chat:7"] {
        assert!(c.chat_history_snapshot(42, key.into(), 1).await.is_err());
    }
    for limit in [0, 201] {
        assert!(c
            .chat_history_snapshot(42, ROOM.into(), limit)
            .await
            .is_err());
    }
    for limit in [0, 101] {
        assert!(c.chat_list_snapshot(42, limit).await.is_err());
    }
    let bootstrap = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        support::source(),
        db.clone(),
    );
    bootstrap.set_principal_user_id(42).await;
    assert!(bootstrap.chat_list_snapshot(42, 1).await.is_err());
    assert!(c.chat_list_snapshot(43, 1).await.is_err());
    c.set_principal_user_id(43).await;
    assert!(c.chat_list_snapshot(43, 1).await.is_err());
    c.set_principal_user_id(42).await;
    let mut ops = project_messages_to_ops(ROOM, &[message(1)], &Default::default()).unwrap();
    ops.messages[0].proto = p::Message {
        target: Some(canonical(DM).unwrap()),
        ..message(1)
    }
    .encode_to_vec();
    db.apply_journal_page_fenced(OWNER, ROOM, &ops, 1, 0)
        .unwrap();
    assert!(c.chat_history_snapshot(42, ROOM.into(), 1).await.is_err());
    assert!(c.chat_list_snapshot(42, 1).await.is_err());
    db.clear_principal(OWNER).unwrap();
    c.suspend().await;
    assert!(c.chat_list_snapshot(42, 1).await.is_err());
}

#[tokio::test]
async fn held_sticker_library_does_not_escape_replacement_or_reset() {
    use tinkle_sdk_storage::{
        cloud::Pass,
        updates::{Applied, Transition},
    };
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let pass = Pass {
        id: 7,
        principal: OWNER.into(),
        incarnation: 0,
    };
    pass.begin(&db).unwrap();
    let position = || pass.position(&db, &deployment).unwrap();
    for change in [Transition::Cut(b"cut"), Transition::Scanned] {
        position().commit(&db, change, || true).unwrap();
    }
    let mut views = position().sticker_refresh(&db, &pass, &deployment).unwrap();
    views.recent = Some(Vec::new());
    let applied = Applied {
        stickers: Some(Box::new(views)),
        ..Default::default()
    };
    position()
        .commit(
            &db,
            Transition::Page {
                next: b"known",
                partial: false,
                applied: &applied,
            },
            || true,
        )
        .unwrap();
    assert_eq!(
        c.local_sticker_library().await.unwrap().recent,
        Some(vec![])
    );
    for reset in [false, true] {
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), c.local_sticker_library());
        let change = async {
            gates.0.notified().await;
            if reset {
                position()
                    .commit(&db, Transition::Reset(b"new"), || true)
                    .unwrap();
            } else {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
    }
    assert!(c.local_sticker_library().await.unwrap().recent.is_none());
}

#[tokio::test]
async fn held_boost_inventory_rejects_withdrawal_and_account_replacement() {
    use tinkle_sdk_storage::boosts::{Inventory, InventorySlot, Room};
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let source = support::trust().outbox_namespace();
    for replace in [false, true] {
        let proof = db.boost_inventory_read(OWNER, &source).unwrap();
        let incarnation = proof.incarnation();
        proof
            .commit(
                &db,
                Inventory {
                    revision: u64::MAX,
                    coverage_revision: 8,
                    slot: Some(InventorySlot {
                        expires_at: 4_000_000_000,
                        target: Some(Room::Group(7)),
                    }),
                },
                || true,
            )
            .unwrap();
        assert_eq!(
            c.local_boost_inventory().await.unwrap().state,
            BoostInventoryState::Assigned {
                owner_revision: u64::MAX,
                expires_at: 4_000_000_000,
                room: BoostRoom::Group(7),
            }
        );
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), c.local_boost_inventory());
        let change = async {
            gates.0.notified().await;
            if replace {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            } else {
                db.withdraw_boost_inventory(OWNER, &source, incarnation, 0, 0)
                    .unwrap();
            }
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
        assert_eq!(
            c.local_boost_inventory().await.unwrap().state,
            BoostInventoryState::Unknown
        );
    }
}

#[tokio::test]
async fn held_boost_policy_cannot_survive_replacement_or_scope_loss() {
    use tinkle_sdk_storage::cloud_config::ConfigRow;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("policy.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    let c = client(Arc::new(open())).await;
    let source = support::trust().outbox_namespace();
    let publish = |revision| {
        let slot = writer.config_slot(OWNER, &source).unwrap();
        let config = ConfigRow {
            revision,
            service: vec![16, 60],
            app_response: vec![18, 0],
        };
        let proof = writer.commit_config_fenced(slot, config, || true).unwrap();
        proof.commit_boost_policy(&writer, 2, || true).unwrap();
    };
    publish(1);
    for replace in [true, false] {
        assert_eq!(
            c.local_boost_policy().await.unwrap().extra_shared_pins,
            Some(2)
        );
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), c.local_boost_policy());
        let change = async {
            gates.0.notified().await;
            if replace {
                publish(2);
            } else {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
    }
    assert_eq!(
        c.local_boost_policy().await.unwrap().extra_shared_pins,
        None
    );
    assert!(!c.is_connected().await);
}

#[tokio::test]
async fn held_snapshots_reject_cross_handle_tombstone_and_owner_aba() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let writer = open();
    let c = client(Arc::new(open())).await;
    put(&writer, &[message(1)]);
    for remove in [true, false] {
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), async {
            if remove {
                c.chat_list_snapshot(42, 1).await.map(|_| ())
            } else {
                c.chat_history_snapshot(42, ROOM.into(), 1)
                    .await
                    .map(|_| ())
            }
        });
        let change = async {
            gates.0.notified().await;
            if remove {
                writer
                    .apply_journal_page_fenced(
                        OWNER,
                        ROOM,
                        &CacheOps {
                            remove_messages: vec![(ROOM.into(), i64::MAX)],
                            ..Default::default()
                        },
                        51,
                        0,
                    )
                    .unwrap();
            } else {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            }
            gates.1.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, change) })
                .await
                .unwrap();
        assert!(matches!(result, Err(TinkleError::Sync(_))));
        assert!(c.chat_list_snapshot(42, 1).await.unwrap().chats.is_empty());
    }
}
