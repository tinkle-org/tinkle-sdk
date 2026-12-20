use super::*;

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";

#[test]
fn channel_history_upgrade_rollback_restart_and_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    db.upsert_chat(
        OWNER,
        &ChatRow {
            chat_id: 7,
            proto: vec![1],
        },
    )
    .unwrap();
    db.save_journal(OWNER, ROOM, 73).unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER channel_reads_withdraw; DROP TRIGGER channel_reads_removed;
             DROP TRIGGER channel_scans_withdraw; DROP TABLE channel_scans_v1;
             DROP TABLE channel_reads_v1;",
        )
        .unwrap();
    drop(db);
    let db = open();
    let reserve = |ids: &[i64], current| {
        db.capture_dialog_scope(OWNER)
            .unwrap()
            .reserve_channel_reads(&db, "a", ROOM, ids, true, || current)
    };
    assert!(reserve(&[1], false).is_err());
    assert!(db.next_unread_repair(OWNER, "a", 0).unwrap().is_none());
    assert!(!db.message_repairs_pending(OWNER, "a").unwrap());
    assert!(db.next_channel_repair(OWNER, "a", 0).unwrap().is_none());
    let ids: Vec<_> = (1..=100).collect();
    reserve(&ids, true).unwrap();
    reserve(&[101], true).unwrap();
    let first = db.next_channel_repair(OWNER, "a", 0).unwrap().unwrap();
    assert_eq!(first.ids(), ids);
    assert!(db.next_channel_repair(OWNER, "b", 0).unwrap().is_none());
    assert!(db.next_channel_repair("user:43", "a", 0).unwrap().is_none());
    reserve(&[100], true).unwrap();
    assert!(first
        .finish(&db, Some(CacheOps::default()), || true)
        .is_err());
    drop(db);
    let db = open();
    let read = || db.next_channel_repair(OWNER, "a", 0).unwrap();
    let batch = read().unwrap();
    assert_eq!(batch.ids().len(), 100);
    assert_eq!(batch.ids().last(), Some(&101));
    assert!(batch
        .finish(&db, Some(CacheOps::default()), || false)
        .is_err());
    read()
        .unwrap()
        .finish(&db, Some(CacheOps::default()), || true)
        .unwrap();
    let last = read().unwrap();
    assert_eq!(last.ids(), [100]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(73));
    db.clear_principal(OWNER).unwrap();
    assert!(last
        .finish(&db, Some(CacheOps::default()), || true)
        .is_err());
    assert!(read().is_none());
}

#[test]
fn channel_history_scan_resumes_between_batches_and_rolls_back_failed_expansion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    db.upsert_chat(
        OWNER,
        &ChatRow {
            chat_id: 7,
            proto: vec![1],
        },
    )
    .unwrap();
    let mut ops = CacheOps::default();
    for seq in 1..=102 {
        ops.messages.push(MessageRow {
            conversation_key: ROOM.into(),
            message_id: 103 - seq,
            peer_kind: "room".into(),
            peer_id: 7,
            from_id: 42,
            body: String::new(),
            proto: vec![1],
            origin_stream: ROOM.into(),
            accept_seq: Some(seq),
            edit_date_secs: None,
            edit_date_nanos: None,
        });
        ops.message_body_revisions.push((103 - seq, 1));
    }
    db.apply_journal_page_fenced(OWNER, ROOM, &ops, 73, 0)
        .unwrap();
    let reads = ChannelReads {
        ids: vec![2],
        through_seq: Some(101),
    };
    db.capture_dialog_scope(OWNER)
        .unwrap()
        .reserve_channel_work(&db, "a", ROOM, &reads, true, || true)
        .unwrap();
    let first = db.next_channel_repair(OWNER, "a", 0).unwrap().unwrap();
    assert_eq!(first.ids(), (3..=102).rev().collect::<Vec<_>>());
    first
        .finish(&db, Some(CacheOps::default()), || true)
        .unwrap();
    drop(db);

    let db = open();
    assert!(db.next_channel_repair(OWNER, "b", 0).unwrap().is_none());
    db.lock()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER reject_scan BEFORE DELETE ON channel_scans_v1
             BEGIN SELECT RAISE(ABORT,'reject'); END;",
        )
        .unwrap();
    assert!(db.next_channel_repair(OWNER, "a", 0).is_err());
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_scan")
        .unwrap();
    let last = db.next_channel_repair(OWNER, "a", 0).unwrap().unwrap();
    assert_eq!(last.ids(), [2]);
    last.finish(&db, Some(CacheOps::default()), || true)
        .unwrap();
    assert!(db.next_channel_repair(OWNER, "a", 0).unwrap().is_none());
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [1]);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(73));
}
