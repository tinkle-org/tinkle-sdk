use super::*;
use crate::cloud::{Pass, Progress};
use crate::history_deletion::HistoryDeletionState;
use crate::tests::{dlg, msg};
use crate::updates::{Applied, Pending, Transition};

const OWNER: &str = "user:42";
const OTHER: &str = "user:43";
const ROOM: &str = "target:room:7";
const SOURCE: &str = "local";

#[test]
fn schema_scopes_every_application_table_to_logout_or_a_surviving_fence() {
    let db = Storage::open_in_memory().unwrap();
    // FTS is maintained by message triggers; shadow pages are not owner rows.
    let sql = db.lock().unwrap();
    let mut tables = sql
        .prepare(
            "SELECT name FROM pragma_table_list WHERE schema='main' AND type='table'
             AND name NOT GLOB 'sqlite_*' ORDER BY name",
        )
        .unwrap();
    let names = tables.query_map([], |r| r.get::<_, String>(0)).unwrap();
    for name in names {
        let name = name.unwrap();
        match name.as_str() {
            // Database identity and the three monotonic per-owner fences survive logout.
            "meta" | "cache_incarnations" | "chat_revisions" | "message_search_revisions" => {}
            // Search document keys are retired by messages_search_delete.
            "message_documents" => assert!(sql
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger'
                     AND name='messages_search_delete' AND tbl_name='messages')",
                    [],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap()),
            _ if Storage::LOGOUT_TABLES.contains(&name.as_str()) => {
                assert!(Storage::has_column(&sql, &name, "principal").unwrap());
            }
            _ => {
                // Remaining projections and scratch belong to an erased parent,
                // sometimes transitively (thread batches, upload negotiation).
                let parents = sql
                    .prepare(
                        "WITH RECURSIVE parent(name) AS (
                           SELECT ?1 UNION SELECT f.\"table\" FROM parent p,
                           pragma_foreign_key_list(p.name) f WHERE f.on_delete='CASCADE')
                         SELECT name FROM parent WHERE name<>?1",
                    )
                    .unwrap()
                    .query_map([&name], |r| r.get::<_, String>(0))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert!(
                    parents
                        .iter()
                        .any(|p| Storage::LOGOUT_TABLES.contains(&p.as_str())),
                    "unclassified table: {name}"
                );
            }
        }
    }
}

fn pass(owner: &str) -> Pass {
    Pass {
        principal: owner.into(),
        incarnation: 0,
        id: 1,
    }
}

fn retain(db: &Storage, owner: &str) -> OutgoingJob {
    let mut job = OutgoingJob {
        job_id: format!("text:{}", u64::MAX),
        source: "a".repeat(64),
        target_key: ROOM.into(),
        method: "/tinkle.v1.MessagesService/SendMessage".into(),
        payload: vec![8, 13],
        state: OutgoingState::Prepared,
        response: vec![],
        last_outcome: None,
        revision: 0,
        cache_generation: db.stream_state(owner, ROOM).unwrap().generation,
        cache_incarnation: 0,
    };
    db.insert_immediate_text(owner, &job).unwrap();
    assert!(db
        .transition_outgoing(owner, &job, OutgoingState::Dispatching, &[])
        .unwrap());
    job.state = OutgoingState::Dispatching;
    job.revision = 1;
    db.begin_history_deletion(owner, SOURCE, 0, ROOM, "original", b"request")
        .unwrap();
    assert_eq!(
        db.reserve_account_deletion(owner, &[7; 32]).unwrap(),
        Some(0)
    );
    job
}

fn check_retained(db: &Storage, owner: &str, job: &OutgoingJob) {
    assert_eq!(
        db.outgoing(owner, &job.source, &job.job_id)
            .unwrap()
            .as_ref(),
        Some(job)
    );
    let deletion = db
        .history_deletion(owner, SOURCE, 0, ROOM)
        .unwrap()
        .unwrap();
    assert_eq!(deletion.uuid, "original");
    assert_eq!(deletion.body, b"request");
    assert_eq!(deletion.state, HistoryDeletionState::Pending);
    assert!(db.account_deletion_pending(owner, &[7; 32]).unwrap());
    let pos = pass(owner).position(db, SOURCE).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert!(pos.pending() == Pending::Refresh);
    assert_eq!(pos.targets(db).unwrap(), [ROOM]);
}

fn seed(db: &Storage, owner: &str) -> OutgoingJob {
    let scan = pass(owner);
    scan.begin(db).unwrap();
    for change in [Transition::Cut(b"start"), Transition::Scanned] {
        scan.position(db, SOURCE)
            .unwrap()
            .commit(db, change, || true)
            .unwrap();
    }
    let generation = db.install_snapshot(owner, ROOM, 47, 0, Some(47)).unwrap();
    let guards = CacheOps {
        remove_messages: vec![(ROOM.into(), 1)],
        body_invalidations: vec![(ROOM.into(), 2, 8)],
        ..Default::default()
    };
    db.apply_journal_page_fenced(owner, ROOM, &guards, 47, generation)
        .unwrap();
    let mut head = dlg(7, 4);
    head.proto = vec![10, 2, 16, 7, 16, 4, 56, 2];
    head.origin_stream.clear();
    db.upsert_dialog(owner, &head).unwrap();
    scan.discover_dialogs(db, SOURCE, &[(ROOM.into(), 2)], true, false, 0)
        .unwrap();
    let journal = scan.next(db, 0).unwrap().unwrap();
    assert!(!journal.history);
    scan.advance(db, &journal, Progress::Complete, None, 0, None)
        .unwrap();
    let history = scan
        .next(db, 0)
        .unwrap()
        .unwrap()
        .with_history_report(2, true);
    assert!(history.history);
    let mut ops = CacheOps::default();
    for id in [4u8, 3] {
        let mut m = msg(id.into());
        m.proto = vec![8, id, 18, 2, 16, 7, 34, 2, 8, 42, 112, id];
        ops.messages.push(m);
        ops.message_body_revisions.push((id.into(), 6));
    }
    let proof = db.capture_message_scope(owner, ROOM).unwrap();
    scan.advance(
        db,
        &history,
        Progress::Complete,
        None,
        0,
        Some((&ops, &proof)),
    )
    .unwrap();
    let applied = Applied {
        targets: vec![ROOM.into()],
        ..Default::default()
    };
    let change = Transition::Page {
        next: b"next",
        partial: false,
        applied: &applied,
    };
    scan.position(db, SOURCE)
        .unwrap()
        .commit(db, change, || true)
        .unwrap();
    assert_eq!(db.history_coverage(owner, ROOM).unwrap(), Some(true));
    assert_eq!(dialogs(db, owner).complete, Some(true));
    retain(db, owner)
}

fn dialogs(db: &Storage, owner: &str) -> LocalDialogPage {
    db.local_dialog_page(owner, SOURCE, DialogFilter::Space(None), None, None, 10)
        .unwrap()
}

#[test]
fn losing_a_cached_row_does_not_manufacture_a_deletion_or_complete_history() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let job = seed(&db, OWNER);
    let before = db.capture_dialog_scope(OWNER).unwrap();
    // Simulate local loss only, with no journal event or authorization signal.
    let removed = db
        .lock()
        .unwrap()
        .execute(
            "DELETE FROM messages WHERE principal=? AND conversation_key=?",
            (OWNER, ROOM),
        )
        .unwrap();
    assert_eq!(removed, 2);
    drop(db);
    let db = Storage::open(path).unwrap();
    assert!(db.check_search_snapshot(&before.snapshot).is_err());
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(47));
    check_retained(&db, OWNER, &job);
    let ops = CacheOps {
        messages: vec![msg(1), msg(2), msg(3)],
        message_body_revisions: vec![(1, 99), (2, 7), (3, 6)],
        ..Default::default()
    };
    let proof = db.capture_message_scope(OWNER, ROOM).unwrap();
    assert_eq!(
        db.hydrate_messages_fenced(OWNER, ROOM, &ops, &proof)
            .unwrap(),
        [3]
    );
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
}

#[test]
fn body_eviction_loses_history_proof_but_not_the_journal_or_intents() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let job = seed(&db, OWNER);
    let held = db.capture_message_scope(OWNER, ROOM).unwrap();
    let ops = CacheOps {
        body_invalidations: vec![(ROOM.into(), 3, 7)],
        ..Default::default()
    };
    db.apply_journal_page_with_scope(OWNER, ROOM, &ops, 47, &held)
        .unwrap();
    drop(db);
    let db = Storage::open_existing(path, &identity).unwrap();
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(
        db.get_messages(OWNER, ROOM, 10, None).unwrap()[0].message_id,
        4
    );
    assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap().len(), 1);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(47));
    assert!(db.stream_state(OWNER, ROOM).unwrap().valid);
    assert_eq!(dialogs(&db, OWNER).complete, Some(true));
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &CacheOps::default(), &held)
        .is_err());
    check_retained(&db, OWNER, &job);
}

#[test]
fn explicit_conversation_clear_retires_coverage_not_deletion_guards_or_work() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let job = seed(&db, OWNER);
    let other = seed(&db, OTHER);
    let held = db.capture_message_scope(OWNER, ROOM).unwrap();
    db.save_journal(OWNER, "target:room:8", 61).unwrap();
    db.mark_rebuild(OWNER, ROOM).unwrap();
    drop(db);
    let db = Storage::open(path).unwrap();
    let state = db.stream_state(OWNER, ROOM).unwrap();
    assert!(!state.valid && state.generation > held.generation());
    assert_eq!(state.head, None);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert_eq!(db.load_journal(OWNER, "target:room:8").unwrap(), Some(61));
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(dialogs(&db, OWNER).complete, None);
    assert!(dialogs(&db, OWNER).heads.is_empty());
    check_retained(&db, OWNER, &job);
    check_retained(&db, OTHER, &other);
    assert_eq!(db.history_coverage(OTHER, ROOM).unwrap(), Some(true));
    db.install_snapshot(OWNER, ROOM, 0, 0, None).unwrap();
    let mut overlap = CacheOps {
        messages: vec![msg(1), msg(2), msg(3)],
        message_body_revisions: vec![(1, 99), (2, 7), (3, 5)],
        ..Default::default()
    };
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &overlap, &held)
        .is_err());
    let fresh = db.capture_message_scope(OWNER, ROOM).unwrap();
    assert!(db
        .hydrate_messages_fenced(OWNER, ROOM, &overlap, &fresh)
        .unwrap()
        .is_empty());
    overlap.message_body_revisions = vec![(1, 99), (2, 8), (3, 6)];
    assert_eq!(
        db.hydrate_messages_fenced(OWNER, ROOM, &overlap, &fresh)
            .unwrap(),
        [2, 3]
    );
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
}

#[test]
fn logout_erases_only_the_retiring_owner_and_fences_reused_pass_ids() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let job = seed(&db, OWNER);
    let other = seed(&db, OTHER);
    let held = pass(OWNER).position(&db, SOURCE).unwrap();
    let proof = db.capture_dialog_scope(OWNER).unwrap();
    for owner in [OWNER, OTHER] {
        let artifacts = db.preparation_directory(owner).unwrap();
        assert!(artifacts.starts_with(dir.path().canonicalize().unwrap()));
        std::fs::create_dir_all(&artifacts).unwrap();
        std::fs::write(artifacts.join("part"), b"pending").unwrap();
    }
    db.clear_principal(OWNER).unwrap();
    drop(db);
    let db = Storage::open(path).unwrap();
    let incarnation = db.principal_cache_incarnation(OWNER).unwrap();
    assert!(incarnation > job.cache_generation);
    assert!(db.check_search_snapshot(&proof.snapshot).is_err());
    assert!(db
        .outgoing(OWNER, &job.source, &job.job_id)
        .unwrap()
        .is_none());
    assert!(db
        .history_deletion(OWNER, SOURCE, incarnation, ROOM)
        .unwrap()
        .is_none());
    assert!(!db.account_deletion_pending(OWNER, &[7; 32]).unwrap());
    assert!(!db.preparation_directory(OWNER).unwrap().exists());
    assert!(db
        .preparation_directory(OTHER)
        .unwrap()
        .join("part")
        .is_file());
    assert_eq!(db.history_coverage(OWNER, ROOM).unwrap(), None);
    assert_eq!(dialogs(&db, OWNER).complete, None);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty());
    check_retained(&db, OTHER, &other);
    assert_eq!(db.history_coverage(OTHER, ROOM).unwrap(), Some(true));
    let next = Pass {
        incarnation,
        ..pass(OWNER)
    };
    next.begin(&db).unwrap();
    let pos = next.position(&db, SOURCE).unwrap();
    assert!(pos.checkpoint().is_none() && pos.targets(&db).unwrap().is_empty());
    assert!(held
        .commit(&db, Transition::Reset(b"late"), || true)
        .is_err());
    let stale = OutgoingJob {
        state: OutgoingState::Prepared,
        revision: 0,
        ..job
    };
    assert!(db.insert_immediate_text(OWNER, &stale).is_err());
}

#[test]
fn missing_empty_or_replaced_database_is_not_an_empty_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let job = seed(&db, OWNER);
    drop(db);
    let saved = dir.path().join("saved");
    std::fs::rename(&file, &saved).unwrap();
    assert!(matches!(
        Storage::open_existing(path, &identity),
        Err(StorageError::Unavailable(_))
    ));
    assert!(!file.exists());
    std::fs::write(&file, []).unwrap();
    assert!(Storage::open_existing(path, &identity).is_err());
    assert_eq!(file.metadata().unwrap().len(), 0);
    let replacement = Storage::open(path).unwrap();
    let before = replacement.authored_cache_identity().unwrap();
    assert_ne!(before, identity);
    assert!(matches!(
        Storage::open_existing(path, &identity),
        Err(StorageError::CacheScopeChanged)
    ));
    assert_eq!(replacement.authored_cache_identity().unwrap(), before);
    let original = Storage::open_existing(saved.to_str().unwrap(), &identity).unwrap();
    check_retained(&original, OWNER, &job);
}

#[test]
fn missing_authored_protections_refuse_both_openers_before_migration() {
    for version in [11, 12, SCHEMA_VERSION] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cache");
        let path = file.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let identity = db.authored_cache_identity().unwrap();
        let job = retain(&db, OWNER);
        let gesture = OutgoingJob {
            job_id: "authored:poll:retired".into(),
            state: OutgoingState::Prepared,
            revision: 0,
            ..job.clone()
        };
        db.insert_outgoing(OWNER, &gesture).unwrap();
        let mut terminal = gesture.clone();
        for state in [OutgoingState::Dispatching, OutgoingState::Rejected] {
            assert!(db
                .transition_outgoing(OWNER, &terminal, state, &[])
                .unwrap());
            terminal.state = state;
            terminal.revision += 1;
        }
        db.dismiss_authored_send(OWNER, &terminal).unwrap();
        assert!(matches!(
            db.insert_outgoing(OWNER, &gesture),
            Err(StorageError::IntentConflict)
        ));
        db.block_authored_lane(OWNER, &job.source, ROOM, "reply", 0)
            .unwrap();
        let blocked = OutgoingJob {
            job_id: "authored:reply:gesture".into(),
            state: OutgoingState::Prepared,
            revision: 0,
            ..job
        };
        assert!(matches!(
            db.insert_outgoing(OWNER, &blocked),
            Err(StorageError::IntentConflict)
        ));
        let conn = db.lock().unwrap();
        conn.execute(
            "UPDATE meta SET value=? WHERE key='schema_version'",
            [version],
        )
        .unwrap();
        conn.execute_batch("DROP TABLE outgoing_authored_dismissed")
            .unwrap();
        drop(conn);
        drop(db);
        let before = std::fs::read(&file).unwrap();
        for result in [Storage::open(path), Storage::open_existing(path, &identity)] {
            assert!(matches!(result, Err(StorageError::Corrupt(_))));
        }
        assert_eq!(std::fs::read(&file).unwrap(), before);
    }
}

#[test]
fn legacy_recovery_tables_install_atomically_and_are_required_after_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let job = seed(&db, OWNER);
    db.block_authored_lane(OWNER, &job.source, ROOM, "reply", 0)
        .unwrap();
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER negative_hold;
             DROP TABLE message_negative_v1;
             DROP TABLE engagement_dispatch_v1;
             DROP TABLE outgoing_action_evidence_v1;
             DROP TRIGGER file_transfer_intent_guard_v1;
             DROP TRIGGER file_transfer_intent_revision_v1;
             DROP TABLE file_upload_negotiations_v1;
             DROP TABLE file_transfer_intents_v1;
             UPDATE meta SET value='12' WHERE key='schema_version';
             CREATE TRIGGER fail_upgrade BEFORE UPDATE ON meta
             WHEN NEW.key='schema_version' AND CAST(NEW.value AS INTEGER)>12
             BEGIN SELECT RAISE(ABORT,'interrupted upgrade'); END;",
        )
        .unwrap();
    drop(db);
    let open = || Storage::open_existing(path, &identity);
    assert!(matches!(open(), Err(StorageError::Unavailable(e)) if e == "interrupted upgrade"));
    let sql = Connection::open(path).unwrap();
    assert!(!sql.table_exists(None, "message_negative_v1").unwrap());
    assert!(!sql.table_exists(None, "engagement_dispatch_v1").unwrap());
    let version = || {
        sql.query_row(
            "SELECT value FROM meta WHERE key='schema_version'",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    assert_eq!(version(), "12");
    sql.execute_batch("DROP TRIGGER fail_upgrade").unwrap();
    for _ in 0..2 {
        let db = open().unwrap();
        assert_eq!(version(), SCHEMA_VERSION.to_string());
        check_retained(&db, OWNER, &job);
        assert!(db.has_table("message_negative_v1").unwrap());
        assert!(db.has_table("engagement_dispatch_v1").unwrap());
        assert!(sql
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM outgoing_authored_dismissed
                 WHERE principal=? AND source=? AND job_id='blocked:target:room:7:reply')",
                (OWNER, &job.source),
                |r| r.get::<_, bool>(0),
            )
            .unwrap());
    }
    sql.execute_batch(
        "DROP TRIGGER negative_hold; DROP TABLE message_negative_v1; DROP TABLE engagement_dispatch_v1;",
    ).unwrap();
    assert!(matches!(open(), Err(StorageError::Corrupt(_))));
    assert!(!sql.table_exists(None, "message_negative_v1").unwrap());
}

#[test]
fn community_upgrade_preserves_pending_operations_and_rolls_back_both_domains() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("community.sqlite");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let job = seed(&db, OWNER);
    db.lock()
        .unwrap()
        .execute_batch(
            "DROP TABLE room_state_v1;
         DROP TABLE bot_settings_v1;
         UPDATE meta SET value='13' WHERE key='schema_version';
         CREATE TRIGGER stop_before_commit BEFORE UPDATE ON meta
         WHEN NEW.key='schema_version' AND CAST(NEW.value AS INTEGER)>13
         BEGIN SELECT RAISE(ABORT,'interrupted community migration'); END;",
        )
        .unwrap();
    drop(db);
    let open = || Storage::open_existing(path, &identity);
    assert!(
        matches!(open(), Err(StorageError::Unavailable(e)) if e == "interrupted community migration")
    );
    let sql = Connection::open(path).unwrap();
    let version = || {
        sql.query_row(
            "SELECT value FROM meta WHERE key='schema_version'",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    assert_eq!(version(), "13");
    for table in ["room_state_v1", "bot_settings_v1"] {
        assert!(!sql.table_exists(None, table).unwrap());
    }
    sql.execute_batch("DROP TRIGGER stop_before_commit")
        .unwrap();
    for _ in 0..2 {
        let db = open().unwrap();
        assert_eq!(version(), SCHEMA_VERSION.to_string());
        check_retained(&db, OWNER, &job);
        for table in ["room_state_v1", "bot_settings_v1"] {
            assert!(db.has_table(table).unwrap());
        }
    }
}

#[test]
fn unmarked_projection_rows_cannot_be_adopted_even_without_their_parent() {
    let mut sql = Connection::open_in_memory().unwrap();
    for table in [
        "group_directory_v1",
        "group_directory_ids_v1",
        "group_display_floor_v1",
        "billing_occurrences_v1",
        "billing_receipts_v1",
        "direct_terminal_v1",
        "saved_daily_ids_v1",
        "social_seen_v1",
        "help_clock_v1",
        "sticker_head_recheck_v1",
    ] {
        let tx = sql.transaction().unwrap();
        tx.execute_batch(&format!(
            "CREATE TABLE {table}(principal TEXT); INSERT INTO {table} VALUES('user:42');"
        ))
        .unwrap();
        assert!(matches!(
            Storage::check_media_encoding(&tx, OpenDatabase::Cache(None)),
            Err(StorageError::Corrupt(_))
        ));
    }
}

#[test]
fn projection_upgrade_rolls_back_and_preserves_retained_work_and_floors() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let path = file.to_str().unwrap();
    let db = Storage::open(path).unwrap();
    let identity = db.authored_cache_identity().unwrap();
    let job = seed(&db, OWNER);
    let position = pass(OWNER).position(&db, SOURCE).unwrap();
    let mut catalog = position.foreground_stickers(&db, "account".into()).unwrap();
    catalog.installed = Some(vec![]);
    position
        .commit_foreground_stickers(&db, &catalog, || true)
        .unwrap();
    db.lock().unwrap().execute_batch(
        "DROP TRIGGER sticker_retain_heads_v1;
         DROP TABLE sticker_head_recheck_v1; DROP TABLE sticker_search_v1;
         DROP TABLE sticker_positions_v1; DROP TABLE sticker_collections_v1;
         DROP TRIGGER social_session_v1; DROP TABLE social_seen_v1;
         DROP TABLE social_rows_v1; DROP TABLE social_lists_v1; DROP TABLE saved_daily_ids_v1;
         DROP TRIGGER boost_started; DROP TRIGGER boost_settled;
         DROP TRIGGER help_pair_publish; DROP TRIGGER help_reference_publish;
         DROP TABLE help_reference_v1; DROP TABLE help_clock_v1;
         DROP TABLE billing_occurrences_v1; DROP TABLE billing_receipts_v1;
         DROP TRIGGER direct_terminal_clear; DROP TABLE direct_terminal_v1;
         DROP TRIGGER group_directory_room_v1; DROP TRIGGER group_directory_reset_v1;
         DROP TRIGGER group_directory_cut_v1; DROP TABLE group_directory_ids_v1;
         DROP TABLE group_directory_v1; DROP TABLE group_display_floor_v1;
         DELETE FROM meta WHERE key='group_directory_v1';
         ALTER TABLE call_lists_v1 DROP COLUMN history_extra;
         INSERT INTO cloud_config_v1 VALUES('user:42','local',77,x'01',x'02');
         INSERT INTO call_direct_floors_v1(principal,deployment,id,ended) VALUES('user:42','local',7,1);
         INSERT INTO boost_policy_clock_v1 VALUES('user:42',37);
         INSERT INTO community_intent_v1 VALUES('user:42','local','boost','original',x'05');
         INSERT INTO background_sync_jobs(principal,job_id,kind,target_key,state,payload,attempts,next_due,claimed_by,updated_at)
            VALUES('user:42','event','push','target:room:7','claimed',x'07',2,1,'worker',9);
         UPDATE meta SET value='16' WHERE key='schema_version';
         CREATE TRIGGER interrupt BEFORE UPDATE ON meta
         WHEN NEW.key='schema_version' AND NEW.value='17'
         BEGIN SELECT RAISE(ABORT,'interrupted'); END;"
    ).unwrap();
    let revision = chat_queries::observation_revision(&db.lock().unwrap(), OWNER).unwrap();
    drop(db);
    let reopen = || Storage::open_existing(path, &identity);
    assert!(matches!(reopen(), Err(StorageError::Unavailable(e)) if e == "interrupted"));
    {
        let sql = Connection::open(path).unwrap();
        assert_eq!(
            Storage::check_database(&sql, OpenDatabase::Cache(Some(&identity))).unwrap(),
            16
        );
        for table in [
            "sticker_search_v1",
            "social_seen_v1",
            "help_clock_v1",
            "billing_receipts_v1",
            "group_display_floor_v1",
            "direct_terminal_v1",
        ] {
            assert!(!sql.table_exists(None, table).unwrap());
        }
        assert!(!Storage::has_column(&sql, "call_lists_v1", "history_extra").unwrap());
        sql.execute_batch("DROP TRIGGER interrupt").unwrap();
    }
    for _ in 0..2 {
        let db = reopen().unwrap();
        check_retained(&db, OWNER, &job);
        assert_eq!(db.chat_revision(OWNER, 0, None).unwrap(), Some(revision));
        let push = db.get_background_job(OWNER, "event").unwrap().unwrap();
        assert_eq!(push.claimed_by.as_deref(), Some("worker"));
        assert_eq!((push.attempts, push.payload), (2, vec![7]));
        let sql = db.lock().unwrap();
        assert_eq!(
            Storage::check_database(&sql, OpenDatabase::Cache(Some(&identity))).unwrap(),
            17
        );
        assert!(sql
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM call_direct_floors_v1 WHERE id=7 AND ended=1)
             AND EXISTS(SELECT 1 FROM boost_policy_clock_v1 WHERE revision=37)
             AND EXISTS(SELECT 1 FROM community_intent_v1 WHERE slot='boost' AND body=x'05')
             AND EXISTS(SELECT 1 FROM help_clock_v1 WHERE revision=1)
             AND EXISTS(SELECT 1 FROM cloud_config_v1 WHERE revision=77)
             AND EXISTS(SELECT 1 FROM sticker_lists_v1 WHERE installed=1)
             AND NOT EXISTS(SELECT 1 FROM sticker_collections_v1)
             AND NOT EXISTS(SELECT 1 FROM help_reference_v1)
             AND NOT EXISTS(SELECT 1 FROM billing_receipts_v1)
             AND NOT EXISTS(SELECT 1 FROM social_lists_v1)
             AND NOT EXISTS(SELECT 1 FROM group_directory_v1)",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
    }
    reopen()
        .unwrap()
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE sticker_head_recheck_v1")
        .unwrap();
    assert!(matches!(reopen(), Err(StorageError::Corrupt(_))));
}

#[test]
fn incompatible_or_damaged_storage_is_refused_without_repair_or_restamping() {
    for fault in [
        "UPDATE meta SET value='future' WHERE key='media_encoding'",
        "UPDATE meta SET value=CAST(value AS INTEGER)+1 WHERE key='schema_version'",
        "UPDATE meta SET value='bad' WHERE key='schema_version'",
        "DELETE FROM meta WHERE key='schema_version'",
        "DELETE FROM meta WHERE key='search_database_id'",
        "DELETE FROM meta WHERE key='authored_database_id'",
        "DROP TABLE outgoing_jobs",
        "DROP TABLE outgoing_authored_imports",
        "DROP TABLE outgoing_attachment_imports",
        "DROP TABLE outgoing_action_evidence_v1",
        "DROP TABLE file_transfer_intents_v1",
        "DROP TABLE file_upload_negotiations_v1",
        "DROP TABLE direct_intent_v1",
        "DROP TABLE direct_terminal_v1",
        "DROP TRIGGER direct_terminal_clear; DROP TABLE direct_terminal_v1",
        "DROP TABLE saved_daily_ids_v1",
        "DROP TABLE social_rows_v1; DROP TABLE social_lists_v1; DROP TABLE social_seen_v1",
        "DROP TABLE help_clock_v1",
        "DROP TABLE help_reference_v1",
        "DROP TABLE billing_occurrences_v1; DROP TABLE billing_receipts_v1",
        "DROP TABLE boost_origin_v1; DROP TABLE boost_repair_v1; DROP TABLE boost_evidence_v1",
        "DROP TABLE group_display_floor_v1",
        "ALTER TABLE call_lists_v1 DROP COLUMN history_extra",
        "DROP TABLE display_revisions_v1",
        "DROP TABLE group_join_v1",
        "DROP TABLE publication_slots_v1",
        "DROP TABLE history_deletion_v1",
        "DROP TABLE dialog_absences",
        "DROP TABLE chat_revisions",
        "DROP TABLE body_read_epochs",
        "DROP TABLE entity_read_epochs",
        "DROP TABLE recipient_account_work_v1",
        "DROP TABLE recipient_account_scope_v1",
        "DROP TABLE message_retry_v1",
        "DROP TABLE message_repairs_v1",
        "DROP TABLE message_body_access_v1",
        "DROP TABLE unread_work",
        "DROP TABLE channel_reads_v1",
        "DROP TABLE engagement_refresh_v1",
        "DROP TABLE engagement_dispatch_v1",
        "DROP TABLE message_negative_v1",
        "DROP TABLE room_state_v1",
        "DROP TABLE bot_settings_v1",
        "DROP TABLE incoming_stream_v1",
        "DROP TABLE incoming_arrivals_v1",
        "DROP TABLE bot_inbox_v1",
        "UPDATE meta SET value='12' WHERE key='schema_version'; DROP TABLE message_negative_v1",
        "UPDATE meta SET value='12' WHERE key='schema_version'; DROP TABLE engagement_dispatch_v1",
        "DROP TABLE message_tombstones",
        "DROP TABLE recipient_targets_v1",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cache");
        let path = file.to_str().unwrap();
        let db = Storage::open(path).unwrap();
        let identity = db.authored_cache_identity().unwrap();
        retain(&db, OWNER);
        db.lock().unwrap().execute_batch(fault).unwrap();
        drop(db);
        let before = std::fs::read(&file).unwrap();
        assert!(
            matches!(Storage::open(path), Err(StorageError::Corrupt(_))),
            "{fault}"
        );
        assert!(Storage::open_existing(path, &identity).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), before, "{fault}");
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cache");
    let bytes = [0x55; 512];
    std::fs::write(&file, bytes).unwrap();
    assert!(matches!(
        Storage::open(file.to_str().unwrap()),
        Err(StorageError::Corrupt(_))
    ));
    assert_eq!(std::fs::read(file).unwrap(), bytes);
}
