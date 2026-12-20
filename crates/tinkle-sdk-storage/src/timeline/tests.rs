use super::*;
use crate::cloud::{Pass, Progress, Work};
use crate::tests::{dlg, msg};

const USER: &str = "user:42";
const ROOM: &str = "target:room:7";

fn page(peer: u8, id: u8, seconds: u8) -> CacheOps {
    let key = format!("target:room:{peer}");
    let mut m = msg(id.into());
    m.conversation_key.clone_from(&key);
    m.origin_stream.clone_from(&key);
    m.peer_id = peer.into();
    // Compact Message with room target, timestamp, thread root 1 and acceptance position.
    m.proto = vec![
        8, id, 18, 2, 16, peer, 34, 2, 8, seconds, 66, 2, 24, 1, 112, id,
    ];
    let mut d = dlg(peer.into(), id.into());
    d.origin_stream = key;
    CacheOps {
        messages: vec![m],
        dialogs: vec![d],
        ..Default::default()
    }
}

#[test]
fn migration_is_atomic_and_heads_use_activity_not_message_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.db");
    let open = || Storage::open(path.to_str().unwrap());
    let db = open().unwrap();
    for (owner, peer, id, time, cursor) in [
        (USER, 7, 98, 1, 17),
        (USER, 8, 2, 100, 17),
        ("user:1", 7, 98, 120, 2),
    ] {
        let mut ops = page(peer, id, time);
        ops.message_body_revisions.push((id.into(), 1));
        db.apply_journal_page_fenced(owner, &format!("target:room:{peer}"), &ops, cursor, 0)
            .unwrap();
    }
    let mut outgoing = OutgoingJob {
        job_id: "pending".into(),
        source: "a".repeat(64),
        target_key: ROOM.into(),
        method: "/tinkle.v1.MessagesService/SendMessage".into(),
        payload: vec![8, 13],
        state: OutgoingState::Prepared,
        response: vec![],
        last_outcome: None,
        revision: 0,
        cache_generation: 0,
        cache_incarnation: 0,
    };
    db.insert_outgoing(USER, &outgoing).unwrap();
    assert!(db
        .transition_outgoing(USER, &outgoing, OutgoingState::Dispatching, &[])
        .unwrap());
    outgoing.state = OutgoingState::Dispatching;
    outgoing.revision = 1;
    let job = BackgroundSyncJob {
        job_id: "repair".into(),
        kind: "sync".into(),
        target_key: ROOM.into(),
        state: "queued".into(),
        payload: vec![1, 2, 3],
        attempts: 2,
        next_due: 123,
        claimed_by: None,
        updated_at: 100,
    };
    assert!(db.enqueue_background_sync_job(USER, &job).unwrap());
    let mut bodies = history(&[(4, 4), (5, 5)]);
    bodies.message_body_revisions = vec![(4, 6), (5, 7)];
    db.apply_journal_page_fenced(USER, ROOM, &bodies, 17, 0)
        .unwrap();
    let guards = CacheOps {
        remove_messages: vec![(ROOM.into(), 4)],
        body_invalidations: vec![(ROOM.into(), 5, 8)],
        ..Default::default()
    };
    db.apply_journal_page_fenced(USER, ROOM, &guards, 17, 0)
        .unwrap();
    drop(db);
    let sql = Connection::open(&path).unwrap();
    sql.execute_batch(
        "DROP VIEW visible_dialog_heads; DELETE FROM message_facts; DROP TABLE history_pages;
         DROP INDEX history_unordered;
         DROP TRIGGER history_retired; DROP TRIGGER history_evicted;
         DROP TRIGGER history_new_head; DROP TRIGGER history_repositioned;
         UPDATE meta SET value='11' WHERE key='schema_version';",
    )
    .unwrap();
    let check_guards = |sql: &Connection| {
        let retained: (i64, i64) = sql
            .query_row(
                "SELECT last_body_revision,minimum_revision FROM message_tombstones
                 JOIN message_body_floors USING(principal,conversation_key)
                 WHERE principal=? AND conversation_key=? AND message_tombstones.message_id=4
                 AND message_body_floors.message_id=5",
                params![USER, ROOM],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(retained, (6, 8));
    };
    // SQLite resolves trigger references at the intermediate search stamp. Probe
    // the backfill with an empty table, then retry with the table missing for DDL.
    for missing in [false, true] {
        let ready = if missing {
            sql.execute_batch("DROP TABLE message_facts").unwrap();
            "EXISTS(SELECT 1 FROM sqlite_master WHERE name='thread_members' AND tbl_name='message_facts')"
        } else {
            "(SELECT count(*) FROM message_facts WHERE thread_root_id=1 AND sent_secs IS NOT NULL)=3"
        };
        sql.execute_batch(&format!(
            "CREATE TRIGGER interrupt BEFORE UPDATE ON meta
             WHEN NEW.key='schema_version' AND NEW.value='{}' AND {ready}
               AND EXISTS(SELECT 1 FROM sqlite_master WHERE name='history_pages')
             BEGIN SELECT RAISE(ABORT,'timeline final stamp'); END;",
            crate::SCHEMA_VERSION
        ))
        .unwrap();
        assert!(matches!(open(), Err(StorageError::Unavailable(e)) if e == "timeline final stamp"));
        assert_eq!(sql.table_exists(None, "message_facts").unwrap(), !missing);
        if !missing {
            assert!(!sql
                .prepare("SELECT 1 FROM message_facts")
                .unwrap()
                .exists([])
                .unwrap());
        }
        assert!(!sql.table_exists(None, "history_pages").unwrap());
        check_guards(&sql);
        assert_eq!(
            sql.query_row(
                "SELECT value FROM meta WHERE key='schema_version'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "11"
        );
        sql.execute_batch("DROP TRIGGER interrupt").unwrap();
    }
    drop(sql);
    let db = open().unwrap();
    check_guards(&db.lock().unwrap());
    assert_eq!(coverage(&db, USER), None);
    assert_eq!(
        db.outgoing(USER, &outgoing.source, &outgoing.job_id)
            .unwrap(),
        Some(outgoing)
    );
    let jobs = db.list_background_sync_jobs(USER, None).unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].payload, job.payload);
    assert_eq!((jobs[0].attempts, jobs[0].next_due), (2, 123));
    let pass = start(&db, USER, 1);
    commit(&db, &pass, &bodies, None).unwrap();
    assert_eq!(coverage(&db, USER), None);
    assert_eq!(db.get_messages(USER, ROOM, 10, None).unwrap().len(), 1);
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(17));
    assert_eq!(db.list_dialogs(USER, 1).unwrap()[0].peer_id, 8);
    assert_eq!(db.local_dialog_heads(USER, 1).unwrap()[0].top_message, 2);
    let mut pinned = dlg(7, 98);
    pinned.pinned = true;
    db.upsert_dialog(USER, &pinned).unwrap();
    assert_eq!(db.local_dialog_heads(USER, 1).unwrap()[0].top_message, 98);
    drop(db);
    let db = open().unwrap();
    let members = |owner| db.thread_members(owner, ROOM, 1).unwrap();
    assert!(members(USER).iter().map(|m| m.id).eq([98]));
    db.mark_rebuild(USER, ROOM).unwrap();
    assert!(members(USER).is_empty());
    assert!(members("user:1").iter().map(|m| m.id).eq([98]));
    db.clear_principal("user:1").unwrap();
    let sql = db.lock().unwrap();
    assert_eq!(
        sql.query_row("SELECT count(*) FROM message_facts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(!sql
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .exists([])
        .unwrap());
}

#[test]
fn only_confirmed_empty_heads_survive_as_empty_until_new_activity() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db, USER, 1);
    for progress in [Progress::Unknown, Progress::Complete] {
        let history = pending(&db, &pass).with_history_report(0, true);
        let fence = db.capture_message_scope(USER, ROOM).unwrap();
        pass.advance(
            &db,
            &history,
            progress,
            None,
            0,
            Some((&CacheOps::default(), &fence)),
        )
        .unwrap();
        assert_eq!(
            coverage(&db, USER),
            Some((None, progress == Progress::Complete))
        );
    }
    db.apply_journal_page_fenced(USER, ROOM, &page(7, 2, 42), 1, 0)
        .unwrap();
    assert_eq!(coverage(&db, USER), None);
    let pass = start(&db, USER, 2);
    commit(&db, &pass, &CacheOps::default(), None).unwrap();
    assert_eq!(coverage(&db, USER), None);
}

fn start(db: &Storage, principal: &str, id: i64) -> Pass {
    let pass = Pass {
        principal: principal.into(),
        id,
        incarnation: db.principal_cache_incarnation(principal).unwrap(),
    };
    pass.begin(db).unwrap();
    pass.discover(db, &[ROOM.into()], 0).unwrap();
    let journal = pass.next(db, 0).unwrap().unwrap();
    assert!(!journal.history);
    pass.advance(db, &journal, Progress::Complete, None, 0, None)
        .unwrap();
    pass
}

fn history(entries: &[(u8, u8)]) -> CacheOps {
    let mut ops = CacheOps::default();
    for &(id, seq) in entries {
        let mut m = page(7, id, 42).messages.remove(0);
        m.accept_seq = Some(seq.into());
        *m.proto.last_mut().unwrap() = seq;
        ops.messages.push(m);
    }
    ops
}

#[test]
fn thread_summary_checks_all_indexed_replies_at_one_revision() {
    let db = Storage::open_in_memory().unwrap();
    let mut ops = history(&[(2, 3), (9, 2)]);
    let mut root = msg(1);
    root.proto = vec![8, 1, 18, 2, 16, 7, 112, 1];
    ops.messages.push(root);
    let mut other = msg(4);
    other.proto = vec![8, 4, 18, 2, 16, 7, 66, 2, 24, 3, 112, 4];
    ops.messages.push(other);
    db.apply_journal_page_fenced(USER, ROOM, &ops, 17, 0)
        .unwrap();
    db.apply_journal_page_fenced("user:1", ROOM, &page(7, 3, 1), 1, 0)
        .unwrap();
    db.apply_journal_page_fenced(USER, "target:room:8", &page(8, 3, 1), 1, 0)
        .unwrap();

    let read = |before, limit| {
        db.local_thread(USER, "deployment", ROOM, 1, before, limit)
            .unwrap()
            .unwrap()
    };
    for (count, expected) in [(1, None), (0, None), (2, Some(2)), (3, Some(3))] {
        db.lock()
            .unwrap()
            .execute(
                "INSERT INTO recipient_threads_v1 VALUES(?,'deployment',?,1,?,NULL,NULL)
                 ON CONFLICT DO UPDATE SET replies=excluded.replies",
                params![USER, ROOM, count],
            )
            .unwrap();
        let revision = db.chat_revision(USER, 0, None).unwrap().unwrap();
        let summary = read(None, 0);
        let first = read(None, 1);
        assert!(first.older.is_some());
        let last = read(first.older, 1);
        let full = read(None, 100);
        assert!(summary.replies.is_empty() && summary.older.is_none());
        assert_eq!((first.replies[0].id, last.replies[0].id), (2, 9));
        assert!(last.older.is_none());
        assert_eq!(full.replies.len(), 2);
        for page in [summary, first, last, full] {
            assert_eq!(page.summary.map(|s| s.count), expected);
        }
        assert_eq!(db.chat_revision(USER, 0, Some(revision)).unwrap(), None);
    }
}

fn coverage(db: &Storage, principal: &str) -> Option<(Option<i64>, bool)> {
    db.lock()
        .unwrap()
        .query_row(
            "SELECT covered_oldest,complete FROM history_pages
             WHERE principal=? AND conversation_key=? AND anchor=0",
            params![principal, ROOM],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .unwrap()
}

fn pending(db: &Storage, pass: &Pass) -> Work {
    let work = pass.next(db, 0).unwrap().unwrap();
    assert!(work.history);
    work
}

fn commit(
    db: &Storage,
    pass: &Pass,
    ops: &CacheOps,
    next: Option<i64>,
) -> Result<(), StorageError> {
    let work = pending(db, pass).with_history_report(0, true);
    let fence = db.capture_message_scope(&pass.principal, ROOM)?;
    let progress = if next.is_some() {
        Progress::More
    } else {
        Progress::Complete
    };
    pass.advance(db, &work, progress, next, 0, Some((ops, &fence)))
}

#[test]
fn authoritative_head_without_a_body_retires_only_contradicted_history() {
    let db = Storage::open_in_memory().unwrap();
    let head = |kind: &str, top| {
        let mut row = dlg(7, top);
        row.origin_stream.clear();
        row.peer_kind = kind.into();
        db.upsert_dialog(USER, &row).unwrap();
    };
    let proof = || db.history_coverage(USER, ROOM).unwrap();
    let pass = start(&db, USER, 1);
    commit(&db, &pass, &CacheOps::default(), None).unwrap();
    head("room", 0);
    head("room", 0);
    assert_eq!(proof(), Some(true));
    head("room", 10);
    assert_eq!(proof(), None);

    let pass = start(&db, USER, 2);
    commit(&db, &pass, &history(&[(90, 9), (10, 10)]), None).unwrap();
    head("room", 10);
    head("user", 11);
    assert_eq!(proof(), Some(true));
    head("room", 11);
    assert_eq!(proof(), None);
    assert_eq!(db.cached_message_ids(USER, ROOM).unwrap().len(), 2);
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(0));

    let pass = start(&db, USER, 3);
    commit(&db, &pass, &history(&[(10, 10)]), Some(10)).unwrap();
    assert_eq!(proof(), Some(false));
    head("chat", 90);
    assert_eq!(proof(), None);
}

#[test]
fn resumed_tail_needs_fresh_head_and_exact_links_before_completion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.db");
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = open();
    let pass = start(&db, USER, 1);
    let head = history(&[(90, 6), (2, 7)]);
    let middle = history(&[(3, 5)]);
    let tail = history(&[(51, 4)]);
    commit(&db, &pass, &head, Some(90)).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(6), false)));
    let held = pending(&db, &pass);
    pass.advance(&db, &held, Progress::Failed, held.offset, 0, None)
        .unwrap();
    assert!(pass.progress(&db).unwrap() == Progress::Failed);
    drop(db);

    let db = open();
    let fresh = start(&db, USER, 2);
    assert_eq!(pending(&db, &fresh).offset, Some(90));
    assert!(pass
        .advance(&db, &held, Progress::Failed, held.offset, 0, None)
        .is_err());
    commit(&db, &fresh, &middle, Some(3)).unwrap();
    commit(&db, &fresh, &tail, None).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(6), false)));
    assert_eq!(pending(&db, &fresh).offset, None);
    commit(&db, &fresh, &head, Some(90)).unwrap();
    commit(&db, &fresh, &middle, Some(3)).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(5), false)));
    commit(&db, &fresh, &tail, None).unwrap();
    drop(db);

    let db = open();
    assert_eq!(coverage(&db, USER), Some((Some(4), true)));
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(0));
    db.mark_rebuild(USER, ROOM).unwrap();
    assert_eq!(coverage(&db, USER), None);
}

#[test]
fn terminal_bounds_do_not_bridge_sparse_mismatched_or_ineligible_pages() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db, USER, 1);
    commit(&db, &pass, &history(&[(8, 6), (7, 4)]), None).unwrap();
    assert_eq!(coverage(&db, USER), Some((None, false)));
    let observed: (i64, i64, bool) = db
        .lock()
        .unwrap()
        .query_row(
            "SELECT oldest,newest,terminal FROM history_pages WHERE anchor=0",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(observed, (4, 6, true));

    let pass = start(&db, USER, 2);
    commit(&db, &pass, &history(&[(8, 6)]), Some(8)).unwrap();
    commit(&db, &pass, &history(&[(7, 4)]), None).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(6), false)));
    let pass = start(&db, USER, 3);
    commit(&db, &pass, &history(&[(8, 6)]), Some(99)).unwrap();
    commit(&db, &pass, &history(&[(2, 5), (7, 4)]), None).unwrap();
    assert_eq!(coverage(&db, USER), Some((None, false)));
    let all = history(&[(8, 6), (2, 5), (7, 4)]);
    for (id, count, explicit, expected) in [
        (4, 4, true, (None, false)),
        (5, 3, false, (None, false)),
        (6, 3, true, (Some(4), true)),
    ] {
        let pass = start(&db, USER, id);
        let work = pending(&db, &pass).with_history_report(count, explicit);
        let fence = db.capture_message_scope(USER, ROOM).unwrap();
        let body = Some((&all, &fence));
        pass.advance(&db, &work, Progress::Complete, None, 0, body)
            .unwrap();
        assert_eq!(coverage(&db, USER), Some(expected));
    }
    // A same-position replacement with TTL withdraws the previously eligible winner.
    let mut ttl = history(&[(2, 5)]);
    ttl.messages[0].proto.extend([104, 1]);
    ttl.messages[0].edit_date_secs = Some(2);
    db.apply_journal_page_fenced(USER, ROOM, &ttl, 1, 0)
        .unwrap();
    assert_eq!(coverage(&db, USER), None);
    let pass = start(&db, USER, 7);
    commit(&db, &pass, &all, None).unwrap();
    assert_eq!(coverage(&db, USER), Some((None, false)));
}

#[test]
fn transaction_failure_preserves_retry_and_eviction_retires_proof() {
    let db = Storage::open_in_memory().unwrap();
    let pass = start(&db, USER, 1);
    commit(&db, &pass, &history(&[(2, 6)]), Some(2)).unwrap();
    let work = pending(&db, &pass);
    let tail = history(&[(9, 5)]);
    let fence = db.capture_message_scope(USER, ROOM).unwrap();
    let empty = CacheOps::default();
    let response = Some((&empty, &fence));
    pass.advance(&db, &work, Progress::Unknown, work.offset, 0, response)
        .unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(6), false)));
    assert_eq!(pending(&db, &pass).offset, work.offset);
    assert!(pass
        .advance(&db, &work, Progress::Complete, None, 0, None)
        .is_err());
    db.lock().unwrap().execute_batch(
        "CREATE TRIGGER stop BEFORE UPDATE ON cloud_work BEGIN SELECT RAISE(ABORT,'stop'); END;",
    ).unwrap();
    assert!(commit(&db, &pass, &tail, None).is_err());
    assert_eq!(coverage(&db, USER), Some((Some(6), false)));
    assert_eq!(pending(&db, &pass).offset, work.offset);
    assert_eq!(db.get_messages(USER, ROOM, 10, None).unwrap().len(), 1);
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER stop")
        .unwrap();
    commit(&db, &pass, &tail, None).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(5), true)));
    let eviction = CacheOps {
        body_invalidations: vec![(ROOM.into(), 9, 2)],
        ..Default::default()
    };
    db.apply_journal_page_fenced(USER, ROOM, &eviction, 1, 0)
        .unwrap();
    assert_eq!(coverage(&db, USER), None);
}

#[test]
fn masked_middle_page_breaks_continuity_until_authorized_repair() {
    let db = Storage::open_in_memory().unwrap();
    let withheld = CacheOps {
        body_invalidations: vec![(ROOM.into(), 9, 3)],
        ..Default::default()
    };
    db.apply_journal_page_fenced(USER, ROOM, &withheld, 12, 0)
        .unwrap();
    let head = history(&[(2, 6)]);
    let mut middle = history(&[(9, 5)]);
    let tail = history(&[(1, 4)]);
    for revision in [2, 3] {
        let pass = start(&db, USER, revision);
        middle.message_body_revisions = vec![(9, revision)];
        commit(&db, &pass, &head, Some(2)).unwrap();
        commit(&db, &pass, &middle, Some(9)).unwrap();
        commit(&db, &pass, &tail, None).unwrap();
        let expected = if revision == 2 {
            (Some(6), false)
        } else {
            (Some(4), true)
        };
        assert_eq!(coverage(&db, USER), Some(expected));
        assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(12));
    }
}

#[test]
fn concurrent_rows_and_cross_account_workers_cannot_certify_a_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.db");
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let writer = Storage::open(path.to_str().unwrap()).unwrap();
    let pass = start(&db, USER, 1);
    let work = pending(&db, &pass).with_history_report(0, true);
    let fence = db.capture_message_scope(USER, ROOM).unwrap();
    let other = start(&writer, "user:1", 1);
    let foreign = writer.capture_message_scope("user:1", ROOM).unwrap();
    let head = history(&[(3, 6)]);
    let body = Some((&head, &foreign));
    assert!(other
        .advance(&writer, &work, Progress::Complete, None, 0, body)
        .is_err());
    commit(&writer, &other, &head, None).unwrap();
    writer
        .apply_journal_page_fenced(USER, ROOM, &history(&[(2, 7)]), 5, 0)
        .unwrap();
    let body = Some((&head, &fence));
    pass.advance(&db, &work, Progress::Complete, None, 0, body)
        .unwrap();
    assert_eq!(coverage(&db, USER), Some((None, false)));
    let fresh = start(&db, USER, 2);
    commit(&db, &fresh, &history(&[(2, 7)]), Some(2)).unwrap();
    writer
        .apply_journal_page_fenced(USER, ROOM, &history(&[(1, 4)]), 6, 0)
        .unwrap();
    commit(&db, &fresh, &head, None).unwrap();
    assert_eq!(coverage(&db, USER), Some((Some(7), false)));
    assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(6));
    db.clear_principal(USER).unwrap();
    assert_eq!(coverage(&db, USER), None);
    assert_eq!(coverage(&db, "user:1"), Some((Some(6), true)));
}
