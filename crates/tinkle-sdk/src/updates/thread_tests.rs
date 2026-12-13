//! Encrypted recipient reads with controllable authoritative responses and real SQLite commits.
use super::*;
use crate::session_review_tests::support;
use p::update::Change;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk_schema::methods::{
    accountservice::GET_SESSIONS,
    messagesservice::{GET_MESSAGES, LIST_THREAD_MESSAGES},
};
use tokio::sync::{mpsc, oneshot};

const USER: &str = "user:42";
const DM: &str = "target:user:7";
const ROOM: &str = "target:room:7";
const ROOT: i64 = 9_007_199_254_740_993;
const REPLY: i64 = i64::MAX;

fn target(key: &str) -> Option<p::Target> {
    Some(parse_target_key(key).unwrap())
}

fn changed(key: &str) -> Change {
    Change::ThreadChanged(p::ThreadChanged {
        target: target(key),
        thread_root_id: ROOT,
    })
}

fn read(key: &str, scope: p::ReadScope) -> Change {
    Change::ReadStateChanged(p::ReadStateChanged {
        target: target(key),
        scope: scope as i32,
        max_message_id: 123,
        unread_count: Some(99),
        thread_root_id: Some(ROOT),
    })
}

fn body(key: &str, id: i64, revision: i64) -> p::Message {
    p::Message {
        target: target(key),
        message_id: id,
        from_id: 7,
        accept_seq: Some(if id == ROOT {
            1
        } else if id == REPLY {
            5
        } else {
            id
        }),
        body_revision: Some(revision),
        message: format!("version {revision}"),
        reply_to: (id != ROOT).then_some(p::MessageReplyHeader {
            thread_root_id: ROOT,
            reply_to_message_id: ROOT,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn listed(key: &str) -> p::ListThreadMessagesResponse {
    p::ListThreadMessagesResponse {
        messages: vec![body(key, REPLY, 2)],
        count: 12,
        read_inbox_max_id: Some(0),
        read_outbox_max_id: (key == DM).then_some(REPLY),
        ..Default::default()
    }
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Vec<u8>>)>;

struct Fixture {
    client: Client,
    reader: Client,
    host: syntra_net::tcp::HostHandle,
    calls: Calls,
    db: Arc<Storage>,
    pass: Pass,
    sql: rusqlite::Connection,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("threads.sqlite");
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let sql = rusqlite::Connection::open(path).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = support::config(listener.local_addr().unwrap());
        let (tx, calls) = mpsc::channel(2);
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let tx = tx.clone();
                    async move {
                        let bytes = if r.method == GET_SESSIONS {
                            vec![]
                        } else {
                            let (send, recv) = oneshot::channel();
                            tx.send((r, send)).await.unwrap();
                            recv.await.unwrap_or_default()
                        };
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(Outcome::Payload(bytes)),
                            })),
                        }
                    }
                },
            )
            .await
            .unwrap()
        });
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            cfg,
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        let g = client.session_generation().unwrap();
        let reader = client
            .for_application_scope(client.reconcile_epoch(), g.source_revision)
            .for_session_generation(g);
        let pass = Pass {
            principal: USER.into(),
            incarnation: db.principal_cache_incarnation(USER).unwrap(),
            id: 41,
        };
        pass.begin(&db).unwrap();
        for action in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, action, || true)
                .unwrap();
        }
        Self {
            client,
            reader,
            host,
            calls,
            db,
            pass,
            sql,
            _dir: dir,
        }
    }

    async fn close(self) {
        assert!(self.calls.is_empty());
        self.client.close().await;
        self.host.close().await;
    }

    async fn step(
        &mut self,
        changes: Vec<Change>,
        serve: impl AsyncFnOnce(&mut Calls),
    ) -> Result<Step, TinkleError> {
        timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(self.reader.update_step(&self.pass, true), async {
                let (r, tx) = self.calls.recv().await.unwrap();
                assert_eq!(r.method, LIST_UPDATES);
                assert_eq!(
                    &*p::ListUpdatesRequest::decode(&*r.payload)
                        .unwrap()
                        .after_checkpoint,
                    b"cut"
                );
                tx.send(
                    p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::Complete(p::UpdateBatch {
                            updates: changes
                                .into_iter()
                                .map(|c| p::Update { change: Some(c) })
                                .collect(),
                            next_state: Some(p::UpdateState {
                                checkpoint: b"next".as_slice().into(),
                            }),
                        })),
                    }
                    .encode_to_vec(),
                )
                .unwrap();
                serve(&mut self.calls).await;
            });
            result
        })
        .await
        .unwrap()
    }

    async fn checkpoint(&self, expected: &[u8]) {
        assert_eq!(
            self.reader.position(&self.pass).await.unwrap().checkpoint(),
            Some(expected)
        );
    }

    fn seed(&self, messages: &[p::Message]) {
        let mut ops =
            crate::cache_projector::project_messages_to_ops(DM, messages, &HashSet::new()).unwrap();
        ops.dialogs.clear();
        let proof = self.db.capture_message_scope(USER, DM).unwrap();
        self.db
            .apply_journal_page_with_scope(USER, DM, &ops, 71, &proof)
            .unwrap();
    }
}

async fn list(calls: &mut Calls, key: &str, response: p::ListThreadMessagesResponse) {
    let (r, tx) = calls.recv().await.unwrap();
    assert_eq!(r.method, LIST_THREAD_MESSAGES);
    assert_eq!(
        p::ListThreadMessagesRequest::decode(&*r.payload).unwrap(),
        p::ListThreadMessagesRequest {
            target: target(key),
            message_id: ROOT,
            limit: 32,
            ..Default::default()
        }
    );
    tx.send(response.encode_to_vec()).unwrap();
}

async fn bodies(calls: &mut Calls, key: &str, ids: &[i64], messages: Vec<p::Message>) {
    let (r, tx) = calls.recv().await.unwrap();
    assert_eq!(r.method, GET_MESSAGES);
    assert_eq!(
        p::GetMessagesRequest::decode(&*r.payload).unwrap(),
        p::GetMessagesRequest {
            target: target(key),
            message_ids: ids.to_vec(),
        }
    );
    tx.send(
        p::GetMessagesResponse {
            messages,
            ..Default::default()
        }
        .encode_to_vec(),
    )
    .unwrap();
}

#[tokio::test]
async fn thread_changed_refreshes_root_and_current_replies_and_withholds_only_direct_misses() {
    let mut f = Fixture::new().await;
    let mut unrelated = body(DM, 4, 1);
    unrelated.reply_to.as_mut().unwrap().thread_root_id = 777;
    let mut photo = body(DM, 2, 1);
    photo.media = Some(p::Media {
        media: Some(p::media::Media::Photo(p::Photo {
            file_id: 81,
            ..Default::default()
        })),
    });
    f.seed(&[body(DM, ROOT, 1), photo, body(DM, 3, 1), unrelated]);
    assert_eq!(f.db.list_message_files(USER, DM, 2).unwrap().len(), 1);
    let old = f.db.capture_message_scope(USER, DM).unwrap();
    let result = f
        .step(vec![changed(DM), changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, 2, 3, REPLY],
                vec![body(DM, REPLY, 3), body(DM, ROOT, 4), body(DM, 3, 2)],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    assert!(f.db.list_message_files(USER, DM, 2).unwrap().is_empty());
    assert_eq!(
        f.db.cached_message_ids(USER, DM).unwrap(),
        [3, 4, ROOT, REPLY]
    );
    let rows = f.db.get_messages(USER, DM, 10, None).unwrap();
    for (row, rev) in rows.iter().zip([2, 1, 4, 3]) {
        assert_eq!(row.body, format!("version {rev}"));
    }
    let delayed = crate::cache_projector::project_message_to_ops(DM, &body(DM, 2, 1)).unwrap();
    assert!(f
        .db
        .hydrate_messages_fenced(USER, DM, &delayed, &old)
        .is_err());
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM message_tombstones", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    f.close().await;
}

#[tokio::test]
async fn thread_read_state_requires_direction_and_commits_only_authoritative_scoped_markers() {
    let mut f = Fixture::new().await;
    let changes = vec![
        read(DM, p::ReadScope::Inbox),
        read(DM, p::ReadScope::Outbox),
    ];
    let result = f
        .step(changes.clone(), async |calls| {
            let mut missing = listed(DM);
            missing.read_outbox_max_id = None;
            list(calls, DM, missing).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
            )
            .await;
        })
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    let mut changes = changes;
    changes.push(read(ROOM, p::ReadScope::Inbox));
    let result = f
        .step(changes, async |calls| {
            for key in [ROOM, DM] {
                list(calls, key, listed(key)).await;
                bodies(
                    calls,
                    key,
                    &[ROOT, REPLY],
                    vec![body(key, ROOT, 1), body(key, REPLY, 2)],
                )
                .await;
            }
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    for (key, outbox) in [(ROOM, None), (DM, Some(REPLY))] {
        let markers: (i32,Option<i64>,Option<i64>) = f.sql.query_row(
            "SELECT replies,inbox,outbox FROM recipient_threads_v1 JOIN recipient_updates_v1 USING(principal,deployment)
             WHERE principal=? AND target=? AND root=?",rusqlite::params![USER,key,ROOT],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(markers, (12, Some(0), outbox));
    }
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM dialogs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    f.reader
        .position(&f.pass)
        .await
        .unwrap()
        .commit(&f.db, Transition::Reset(b"rebuild"), || true)
        .unwrap();
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM recipient_threads_v1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    f.close().await;
}

#[tokio::test]
async fn missing_root_withdraws_cached_thread_without_advancing_or_tombstoning() {
    let mut f = Fixture::new().await;
    f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 1)]);
    let result = f
        .step(vec![changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(calls, DM, &[ROOT, REPLY], vec![body(DM, REPLY, 2)]).await;
        })
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 2)]);
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap(), [ROOT, REPLY]);
    f.close().await;
}

#[tokio::test]
async fn later_thread_failure_preserves_withholding_and_rolls_back_positive_work() {
    let mut f = Fixture::new().await;
    let mut missing = body(DM, 2, 1);
    missing.target = target(ROOM);
    let mut ops = crate::cache_projector::project_message_to_ops(ROOM, &missing).unwrap();
    ops.dialogs.clear();
    let proof = f.db.capture_message_scope(USER, ROOM).unwrap();
    f.db.apply_journal_page_with_scope(USER, ROOM, &ops, 19, &proof)
        .unwrap();
    let result = f
        .step(
            vec![changed(ROOM), read(DM, p::ReadScope::Inbox)],
            async |calls| {
                list(calls, ROOM, listed(ROOM)).await;
                bodies(
                    calls,
                    ROOM,
                    &[ROOT, 2, REPLY],
                    vec![body(ROOM, ROOT, 1), body(ROOM, REPLY, 2)],
                )
                .await;
                list(calls, DM, Default::default()).await;
                bodies(calls, DM, &[ROOT], vec![body(DM, ROOT, 1)]).await;
            },
        )
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    assert_eq!(f.db.load_journal(USER, ROOM).unwrap(), Some(19));
    f.close().await;
}

#[tokio::test]
async fn thread_commit_rejects_a_withheld_root_below_the_revision_floor() {
    let mut f = Fixture::new().await;
    let proof = f.db.capture_message_scope(USER, DM).unwrap();
    let ops = tinkle_sdk_storage::CacheOps {
        body_invalidations: vec![(DM.into(), ROOT, 7)],
        ..Default::default()
    };
    f.db.apply_journal_page_with_scope(USER, DM, &ops, 2, &proof)
        .unwrap();
    let result = f
        .step(vec![changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, REPLY, 2), body(DM, ROOT, 6)],
            )
            .await;
        })
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(2));
    f.close().await;
}

#[tokio::test]
async fn thread_scope_revision_and_concurrent_removal_block_the_entire_page() {
    let mut f = Fixture::new().await;
    let mut wrong = body(DM, REPLY, 2);
    wrong.reply_to.as_mut().unwrap().thread_root_id = 999;
    for bad in [
        wrong,
        body(ROOM, REPLY, 2),
        body(DM, REPLY, 1),
        body(DM, 77, 5),
    ] {
        let result = f
            .step(vec![changed(DM)], async move |calls| {
                list(calls, DM, listed(DM)).await;
                bodies(calls, DM, &[ROOT, REPLY], vec![body(DM, ROOT, 1), bad]).await;
            })
            .await;
        assert!(result.is_err());
        f.checkpoint(b"cut").await;
        assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    }
    let db = f.db.clone();
    let result = f
        .step(vec![changed(DM)], async move |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
            )
            .await;
            let proof = db.capture_message_scope(USER, DM).unwrap();
            let ops = tinkle_sdk_storage::CacheOps {
                remove_messages: vec![(DM.into(), REPLY)],
                ..Default::default()
            };
            db.apply_journal_page_with_scope(USER, DM, &ops, 1, &proof)
                .unwrap();
        })
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.close().await;
}

#[test]
fn thread_selectors_reject_invalid_roots_and_room_outbox_and_keep_dialog_reads_separate() {
    let mut page = Page::default();
    assert!(page.project(read(ROOM, p::ReadScope::Outbox), "").is_err());
    assert!(page
        .project(
            Change::ThreadChanged(p::ThreadChanged {
                target: target(DM),
                thread_root_id: 0
            }),
            ""
        )
        .is_err());
    let Change::ReadStateChanged(mut hint) = read(DM, p::ReadScope::Inbox) else {
        unreachable!()
    };
    hint.thread_root_id = Some(-1);
    assert!(page.project(Change::ReadStateChanged(hint), "").is_err());
    hint.thread_root_id = None;
    page.project(Change::ReadStateChanged(hint), "").unwrap();
    assert!(page.threads.is_empty());
    assert!(page.applied.refresh);
}
