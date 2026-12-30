use super::*;
use Delivery::*;

#[test]
fn invalid_scopes_cannot_trigger_dialog_or_journal_reads() {
    use crate::response_updates::hints;
    let read = p::ReadStateChanged {
        target: target(),
        scope: 1,
        ..Default::default()
    };
    for change in [
        Change::ReadStateChanged(p::ReadStateChanged { scope: 2, ..read }),
        Change::ReadStateChanged(p::ReadStateChanged {
            unread_count: Some(-1),
            ..read
        }),
        Change::ReadStateChanged(p::ReadStateChanged {
            max_message_id: 5,
            thread_root_id: Some(5),
            ..read
        }),
        Change::MessagePinsChanged(p::MessagePinsChanged {
            target: target(),
            message_ids: vec![8, 8],
            ..Default::default()
        }),
        Change::MessageChanged(p::MessageChanged {
            target: target(),
            message_id: 8,
            body_revision: 9,
            ..Default::default()
        }),
        Change::MessagesRemoved(p::MessagesRemoved {
            target: target(),
            removals: vec![p::MessageRemoval {
                message_id: 8,
                scope: 0,
                message_revision: None,
            }],
        }),
    ] {
        let entry = p::Update {
            change: Some(change.clone()),
        };
        assert!(Page::new(OWNER.into()).project(change, "unused").is_err());
        assert!(Client::unread_hint(&entry).is_none());
        let demand = hints(std::slice::from_ref(&entry));
        assert!(!demand.dialogs && demand.targets.is_empty(), "{entry:?}");
    }
    for count in [None, Some(0)] {
        let entry = p::Update {
            change: Some(Change::ReadStateChanged(p::ReadStateChanged {
                unread_count: count,
                ..read
            })),
        };
        assert!(Client::unread_hint(&entry).is_some());
        assert!(hints(&[entry]).dialogs);
    }
}

#[test]
fn ambiguous_read_target_is_rejected_before_merge_on_every_ingress() {
    use crate::session_review_tests::mutation_response::{joined, message, scalar};
    let leaf = joined([
        message(1, scalar(1, 42)),
        message(1, scalar(2, 7)),
        scalar(2, 1),
    ]);
    let entry = message(16, &leaf);
    let live = prost_types::Any {
        type_url: "type.googleapis.com/tinkle.v1.ReadStateChanged".into(),
        value: leaf,
    };
    assert!(tinkle_sdk_schema::sync::notification(&live.encode_to_vec()).is_err());
    assert!(decode_entry(&entry).is_err());
    assert!(crate::service_catalog::mutation_response::validate(
        rpc::SEND_REACTION,
        &message(4, &entry)
    )
    .is_err());
}

#[derive(Debug)]
enum Delivery {
    Live,
    Reply,
    Replay,
    Remove,
}

fn photo(revision: i64, file_id: i64) -> p::Message {
    p::Message {
        from_id: 42,
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id,
                ..Default::default()
            })),
        }),
        ..body(8, revision)
    }
}

async fn notify(c: &Client, host: &syntra_net::tcp::HostHandle, name: &str, change: &impl Message) {
    let generation = c.session_generation().unwrap();
    let before = generation.dialogs.revision();
    host.host
        .notify(
            prost_types::Any {
                type_url: format!("type.googleapis.com/tinkle.v1.{name}"),
                value: change.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    // The pump signals dialog demand after persistence, even for a no-op body.
    timeout(PAGE_TIME, generation.dialogs.changed_since(before))
        .await
        .expect("notification was not processed");
}

fn check(db: &Storage, pass: &Pass, deployment: &str, checkpoint: &[u8], removed: bool) -> i64 {
    let pos = pass.position(db, deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(checkpoint));
    assert_eq!(pos.pending() == Pending::Refresh, checkpoint == b"next");
    assert!(pass.position(db, "other").unwrap().checkpoint().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(101));
    assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    assert!(db.cached_message_ids("user:43", ROOM).unwrap().is_empty());
    assert!(db.list_dialogs(OWNER, 1).unwrap().is_empty());
    let snap = db.capture_search_snapshot(OWNER).unwrap();
    let retained = db.search_reference(&snap, ROOM, 8).unwrap();
    assert_eq!(
        retained.map(|bytes| p::Message::decode(&*bytes).unwrap()),
        (!removed).then(|| photo(7, 71))
    );
    assert_eq!(db.file_refcount(OWNER, "", 11).unwrap(), 0);
    assert_eq!(db.file_refcount(OWNER, "", 31).unwrap(), 0);
    assert_eq!(
        db.file_refcount(OWNER, "", 71).unwrap(),
        if removed { 0 } else { 1 }
    );
    db.chat_revision(OWNER, pass.incarnation, None)
        .unwrap()
        .unwrap()
}

async fn exercise(order: &[Delivery]) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let pass = Pass {
        id: 5,
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
    };
    let edit = |message| p::MessageEdited {
        message: Some(message),
    };
    let current = edit(photo(7, 71));
    let older = edit(photo(3, 31));
    let entries = [current.clone(), current.clone(), older.clone()]
        .into_iter()
        .map(|x| p::Update {
            change: Some(Change::MessageEdited(x)),
        })
        .collect();
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, reads) = delivery_fixture(db.clone(), entries, edits.clone(), Some(&pass)).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let deployment = reader.recipient_deployment().await.unwrap();
    // Seed the original body and the post-cut stream generation, not just its cursor.
    let mut original = crate::cache_projector::project_message_to_ops(ROOM, &photo(1, 11)).unwrap();
    original.dialogs.clear();
    let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.apply_journal_page_with_scope(OWNER, ROOM, &original, 101, &scope)
        .unwrap();
    assert_eq!(db.file_refcount(OWNER, "", 11).unwrap(), 1);
    let mut checkpoint = b"cut".as_slice();
    let mut revision = db
        .chat_revision(OWNER, pass.incarnation, None)
        .unwrap()
        .unwrap();
    let mut removed = false;
    for (index, delivery) in order.iter().enumerate() {
        match delivery {
            Live => {
                notify(&c, &host, "MessageEdited", &current).await;
                let first = check(&db, &pass, &deployment, checkpoint, removed);
                notify(&c, &host, "MessageEdited", &current).await;
                notify(&c, &host, "MessageEdited", &older).await;
                assert_eq!(check(&db, &pass, &deployment, checkpoint, removed), first);
            }
            Reply => {
                let request = p::EditMessageRequest {
                    target: target(),
                    message_id: 8,
                    message: Some("body 7".into()),
                    ..Default::default()
                };
                timeout(PAGE_TIME, c.messages().edit_message(request))
                    .await
                    .unwrap()
                    .unwrap();
            }
            Replay => {
                let step = reader.update_step(&pass, true).await.unwrap();
                assert!(matches!(step, Step::Rescan));
                checkpoint = b"next";
            }
            Remove => {
                let removal = p::MessagesRemoved {
                    target: target(),
                    removals: vec![p::MessageRemoval {
                        message_id: 8,
                        scope: 1,
                        message_revision: Some(7),
                    }],
                };
                notify(&c, &host, "MessagesRemoved", &removal).await;
                removed = true;
            }
        }
        let after = check(&db, &pass, &deployment, checkpoint, removed);
        if matches!(delivery, Live | Reply) {
            assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
        }
        if index == 0 || matches!(delivery, Remove) {
            assert!(after > revision, "missing chat change after {delivery:?}");
        } else {
            assert_eq!(after, revision, "repeat chat change after {delivery:?}");
        }
        revision = after;
    }
    c.close().await;
    host.close().await;
    drop((reader, c, db));
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    let db = open();
    assert_eq!(check(&db, &pass, &deployment, b"next", removed), revision);
    if removed {
        // A missing row alone would not prove a terminal tombstone survived.
        let mut ops = crate::cache_projector::project_message_to_ops(ROOM, &photo(7, 71)).unwrap();
        ops.dialogs.clear();
        let scope = db.capture_message_scope(OWNER, ROOM).unwrap();
        let visible = db
            .hydrate_messages_fenced(OWNER, ROOM, &ops, &scope)
            .unwrap();
        assert!(visible.is_empty());
        assert_eq!(check(&db, &pass, &deployment, b"next", true), revision);
    }
    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
    assert!(!db.message_repairs_pending("user:43", &deployment).unwrap());
    assert!(!db.message_repairs_pending(OWNER, "other").unwrap());
}

#[tokio::test]
async fn live_edit_is_not_republished_by_ordinary_reply_or_recipient_replay() {
    exercise(&[Live, Reply, Replay]).await;
}

#[tokio::test]
async fn ordinary_edit_is_not_republished_by_replay_or_live_delivery() {
    exercise(&[Reply, Replay, Live]).await;
}

#[tokio::test]
async fn recipient_edit_is_not_republished_by_live_delivery_or_ordinary_reply() {
    exercise(&[Replay, Live, Reply]).await;
}

#[tokio::test]
async fn live_removal_blocks_the_same_edit_in_replies_notifications_and_replay() {
    exercise(&[Live, Remove, Reply, Live, Replay]).await;
}

fn marker(id: i64, revision: i64) -> p::MessageChanged {
    p::MessageChanged {
        target: target(),
        message_id: id,
        body_revision: revision,
        change_kind: p::TargetChangeKind::Poll as i32,
        ..Default::default()
    }
}

async fn persisted_reply(entries: Vec<p::Update>) -> (Storage, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = Arc::new(open());
    db.upsert_chat(
        OWNER,
        &crate::cache_projector::encode_chat_row(&p::Chat {
            chat_id: 7,
            chat_type: p::ChatType::Channel as i32,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let edits = Arc::new(AtomicUsize::new(0));
    let (c, host, reads) = fixture(db.clone(), entries, edits.clone()).await;
    let deployment = c.recipient_deployment().await.unwrap();
    let result = timeout(
        PAGE_TIME,
        c.messages().edit_message(p::EditMessageRequest {
            target: target(),
            message_id: 8,
            message: Some("body 7".into()),
            ..Default::default()
        }),
    )
    .await;
    c.close().await;
    host.close().await;
    drop((c, db));
    result.unwrap().unwrap();
    assert_eq!(edits.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    let db = open();
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    (db, deployment, dir)
}

#[tokio::test]
async fn invalid_poll_marker_leaves_no_persisted_repair() {
    let invalid = p::MessageChanged {
        representation_revision: Some(1),
        ..marker(9, 50)
    };
    let (db, scope, _dir) = persisted_reply(vec![p::Update {
        change: Some(Change::MessageChanged(invalid)),
    }])
    .await;
    assert!(db
        .next_engagement_refresh(OWNER, &scope, 0)
        .unwrap()
        .is_none());
    assert!(db.next_channel_repair(OWNER, &scope, 0).unwrap().is_none());
    assert!(!db.message_repairs_pending(OWNER, &scope).unwrap());
}

#[tokio::test]
async fn duplicate_bodies_preserve_exact_marker_repair_in_either_order() {
    let update = |change| p::Update {
        change: Some(change),
    };
    let body = update(Change::MessageEdited(p::MessageEdited {
        message: Some(photo(7, 71)),
    }));
    for markers_first in [true, false] {
        let mut entries = vec![body.clone(); 101];
        let mut markers = vec![update(Change::MessageChanged(marker(9, 5))); 101];
        markers.push(update(Change::MessageChanged(marker(10, 1))));
        markers.push(update(Change::MessageChanged(marker(9, 7))));
        markers.push(update(Change::MessageChanged(p::MessageChanged {
            representation_revision: Some(1),
            ..marker(9, 50)
        })));
        if markers_first {
            std::mem::swap(&mut entries, &mut markers);
        }
        entries.extend(markers);
        let (db, scope, _dir) = persisted_reply(entries).await;
        assert!(db.message_repairs_pending(OWNER, &scope).unwrap());
        assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [8]);
        assert_eq!(db.file_refcount(OWNER, "", 71).unwrap(), 1);
        let exact = db.next_channel_repair(OWNER, &scope, 0).unwrap();
        assert_eq!(
            exact.map(|job| job.ids()),
            Some(vec![9, 10]),
            "markers_first={markers_first}"
        );
        let mut polls = Vec::new();
        let mut after = 0;
        while let Some(job) = db.next_engagement_refresh(OWNER, &scope, after).unwrap() {
            assert_eq!(job.target, ROOM);
            polls.push((job.message_id, job.minimum));
            after = job.serial;
        }
        polls.sort_unstable();
        assert_eq!(polls, [(9, 7), (10, 1)]);
    }
}

#[tokio::test]
async fn exact_marker_batches_keep_distinct_ids_and_honor_terminal_removal() {
    let mut entries: Vec<_> = (1..=102)
        .map(|id| p::Update {
            change: Some(Change::MessageChanged(if id == 101 {
                p::MessageChanged {
                    change_kind: p::TargetChangeKind::Deleted as i32,
                    ..marker(id, 2)
                }
            } else {
                marker(id, 2)
            })),
        })
        .collect();
    entries.push(entries[0].clone());
    entries.push(p::Update {
        change: Some(Change::MessagesRemoved(p::MessagesRemoved {
            target: target(),
            removals: vec![p::MessageRemoval {
                message_id: 101,
                scope: 1,
                message_revision: None,
            }],
        })),
    });
    let (db, scope, _dir) = persisted_reply(entries).await;
    let next = |after| db.next_channel_repair(OWNER, &scope, after).unwrap();
    let first = next(0).unwrap();
    assert_eq!(first.ids(), (1..=100).collect::<Vec<_>>());
    let last = next(first.serial()).unwrap();
    assert_eq!(last.ids(), [102]);
    assert!(next(last.serial()).is_none());
    let mut after = 0;
    for id in (1..=100).chain([102]) {
        let poll = db
            .next_engagement_refresh(OWNER, &scope, after)
            .unwrap()
            .unwrap();
        assert_eq!((poll.message_id, poll.minimum), (id, 2));
        after = poll.serial;
    }
    assert!(db
        .next_engagement_refresh(OWNER, &scope, after)
        .unwrap()
        .is_none());
}
