//! Encrypted recipient reads with controllable authoritative responses and real SQLite commits.
#[path = "activity_tests.rs"]
mod activity;
#[path = "thread_scratch_tests.rs"]
mod scratch;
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

#[path = "thread_lists_tests.rs"]
mod lists;
#[path = "unread_tests.rs"]
mod unread_tests;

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
    dir: tempfile::TempDir,
}

impl Fixture {
    fn returning() -> TrustSource {
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        }
    }

    async fn new() -> Self {
        Self::open(tempfile::tempdir().unwrap(), 41).await
    }

    async fn open(dir: tempfile::TempDir, pass_id: i64) -> Self {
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
                        } else if r.method
                            == tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE
                        {
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(r.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec()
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
        let client = Client::new_sqlite(cfg, Self::returning(), db.clone());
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
            id: pass_id,
        };
        pass.begin(&db).unwrap();
        if reader.position(&pass).await.unwrap().checkpoint().is_none() {
            for action in [Transition::Cut(b"cut"), Transition::Scanned] {
                reader
                    .position(&pass)
                    .await
                    .unwrap()
                    .commit(&db, action, || true)
                    .unwrap();
            }
        }
        Self {
            client,
            reader,
            host,
            calls,
            db,
            pass,
            sql,
            dir,
        }
    }

    async fn close(mut self) -> tempfile::TempDir {
        if let Ok((r, _)) = self.calls.try_recv() {
            panic!("unexpected {}", r.method);
        }
        self.client.close().await;
        self.host.close().await;
        self.dir
    }

    async fn step(
        &mut self,
        changes: Vec<Change>,
        serve: impl AsyncFnOnce(&mut Calls),
    ) -> Result<Step, TinkleError> {
        self.step_from(b"cut", b"next", changes, serve).await
    }

    async fn step_from(
        &mut self,
        after: &[u8],
        next: &'static [u8],
        changes: Vec<Change>,
        serve: impl AsyncFnOnce(&mut Calls),
    ) -> Result<Step, TinkleError> {
        timeout(Duration::from_secs(8), async {
            let (result, ()) = tokio::join!(self.reader.update_step(&self.pass, true), async {
                let (r, tx) = self.calls.recv().await.unwrap();
                assert_eq!(r.method, LIST_UPDATES);
                assert_eq!(
                    &*p::ListUpdatesRequest::decode(&*r.payload)
                        .unwrap()
                        .after_checkpoint,
                    after
                );
                tx.send(
                    p::ListUpdatesResponse {
                        result: Some(p::list_updates_response::Result::Complete(p::UpdateBatch {
                            updates: changes
                                .into_iter()
                                .map(|c| p::Update { change: Some(c) })
                                .collect(),
                            next_state: Some(p::UpdateState {
                                checkpoint: next.into(),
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
    let mut edge = None;
    for chunk in response.messages.chunks(32) {
        let mut page = response.clone();
        page.messages = chunk.to_vec();
        list_page(calls, key, edge, page).await;
        edge = chunk.last().map(|m| m.message_id);
    }
    let mut end = response;
    end.messages.clear();
    list_page(calls, key, edge, end).await;
}

async fn list_page(
    calls: &mut Calls,
    key: &str,
    offset_id: Option<i64>,
    response: p::ListThreadMessagesResponse,
) {
    let (r, tx) = calls.recv().await.unwrap();
    assert_eq!(r.method, LIST_THREAD_MESSAGES);
    assert_eq!(
        p::ListThreadMessagesRequest::decode(&*r.payload).unwrap(),
        p::ListThreadMessagesRequest {
            target: target(key),
            message_id: ROOT,
            offset_id,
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
async fn short_pages_resume_after_restart_and_rotate_to_another_target() {
    let mut f = Fixture::new().await;
    let changes = vec![changed(ROOM), changed(DM)];
    let first = f
        .step(changes.clone(), async |calls| {
            let mut edge = None;
            for seq in (10..42).rev() {
                let mut m = body(ROOM, 100 - seq, 2);
                m.accept_seq = Some(seq);
                let mut page = listed(ROOM);
                page.count = 32;
                page.messages = vec![m];
                list_page(calls, ROOM, edge, page).await;
                edge = Some(100 - seq);
            }
        })
        .await;
    assert!(matches!(first, Ok(Step::More)));
    f.checkpoint(b"cut").await;
    let mut f = Fixture::open(f.close().await, 42).await;
    let second = f
        .step(changes, async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
            )
            .await;
            // Even exactly count replies must be followed to the empty page.
            let mut end = listed(ROOM);
            end.count = 32;
            end.messages.clear();
            list_page(calls, ROOM, Some(90), end).await;
            let ids: Vec<_> = [ROOT].into_iter().chain(59..=90).collect();
            let mut messages = vec![body(ROOM, ROOT, 1)];
            for id in 59..=90 {
                let mut m = body(ROOM, id, 2);
                m.accept_seq = Some(100 - id);
                messages.push(m);
            }
            bodies(calls, ROOM, &ids, messages).await;
        })
        .await;
    assert!(matches!(second, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    assert_eq!(f.db.cached_message_ids(USER, ROOM).unwrap().len(), 33);
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap().len(), 2);
    f.close().await;
}

#[tokio::test]
async fn oversized_exact_response_reduces_once_then_fails_at_one_selector() {
    let mut f = Fixture::new().await;
    let mut huge = body(DM, ROOT, 1);
    huge.message = "x".repeat(1_100_000);
    let first = f
        .step(vec![changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(calls, DM, &[ROOT, REPLY], vec![huge.clone()]).await;
        })
        .await;
    assert!(matches!(first, Ok(Step::More)));
    let second = f
        .step(vec![changed(DM)], async |calls| {
            bodies(calls, DM, &[ROOT], vec![huge]).await;
        })
        .await;
    assert!(second.is_err());
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn changed_projection_discards_completed_sibling_and_pending_list_edge() {
    let mut f = Fixture::new().await;
    let changes = vec![changed(ROOM), changed(DM)];
    let first = f
        .step(changes.clone(), async |calls| {
            list(calls, ROOM, listed(ROOM)).await;
            bodies(
                calls,
                ROOM,
                &[ROOT, REPLY],
                vec![body(ROOM, ROOT, 1), body(ROOM, REPLY, 2)],
            )
            .await;
            let mut edge = None;
            for id in (100..129).rev() {
                let mut page = listed(DM);
                page.count = 29;
                page.messages = vec![body(DM, id, 2)];
                list_page(calls, DM, edge, page).await;
                edge = Some(id);
            }
        })
        .await;
    assert!(matches!(first, Ok(Step::More)));
    f.checkpoint(b"cut").await;
    assert!(f.db.cached_message_ids(USER, ROOM).unwrap().is_empty());
    f.seed(&[body(DM, ROOT, 8)]);
    let result = f
        .step(changes, async |calls| {
            for key in [ROOM, DM] {
                list(calls, key, listed(key)).await;
                bodies(
                    calls,
                    key,
                    &[ROOT, REPLY],
                    vec![body(key, ROOT, 9), body(key, REPLY, 2)],
                )
                .await;
            }
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap(), [ROOT, REPLY]);
    assert_eq!(
        f.sql
            .query_row(
                "SELECT min(body_revision) FROM messages WHERE message_id=?",
                [ROOT],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        9
    );
    f.close().await;
}

#[tokio::test]
async fn late_cycles_changed_markers_and_wrong_scope_stop_without_a_cut() {
    let mut f = Fixture::new().await;
    for cause in ["cycle", "scope", "sequence", "marker", "count"] {
        let result = f
            .step(vec![changed(DM)], async |calls| {
                list_page(calls, DM, None, listed(DM)).await;
                let mut older = listed(DM);
                older.messages = vec![body(DM, 4, 2)];
                list_page(calls, DM, Some(REPLY), older.clone()).await;
                older.messages = vec![body(DM, 3, 2)];
                match cause {
                    "cycle" => older.messages[0].message_id = REPLY,
                    "scope" => older.messages[0].target = target(ROOM),
                    "sequence" => older.messages[0].accept_seq = Some(4),
                    "marker" => older.read_inbox_max_id = None,
                    _ => older.count = 13,
                }
                list_page(calls, DM, Some(4), older).await;
            })
            .await;
        assert!(result.is_err(), "{cause}");
        f.checkpoint(b"cut").await;
        assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    }
    f.close().await;
}

#[tokio::test]
async fn stalled_later_list_resumes_at_last_durable_edge() {
    let mut f = Fixture::new().await;
    let mut late = None;
    let result = f
        .step(vec![changed(DM)], async |calls| {
            list_page(calls, DM, None, listed(DM)).await;
            let (request, reply) = calls.recv().await.unwrap();
            assert_eq!(request.method, LIST_THREAD_MESSAGES);
            late = Some(reply);
        })
        .await;
    assert!(result.is_err());
    f.checkpoint(b"cut").await;
    drop(late);
    let mut f = Fixture::open(f.close().await, 44).await;
    let result = f
        .step(vec![changed(DM)], async |calls| {
            let mut end = listed(DM);
            end.messages.clear();
            list_page(calls, DM, Some(REPLY), end).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    f.close().await;
}

#[tokio::test]
async fn large_cached_payloads_resume_exact_batches_without_publishing_a_prefix() {
    let mut f = Fixture::new().await;
    let large = |id, rev| {
        let mut m = body(DM, id, rev);
        m.message = "x".repeat(8_000);
        m
    };
    for range in [100..200, 200..300, 300..401] {
        f.seed(&range.map(|id| large(id, 1)).collect::<Vec<_>>());
    }
    let result = f
        .step(vec![changed(DM)], async |calls| {
            let mut page = listed(DM);
            page.count = 301;
            list(calls, DM, page).await;
            let ids: Vec<_> = [ROOT].into_iter().chain(100..199).collect();
            // One exact omission must survive cancellation and reopening.
            bodies(
                calls,
                DM,
                &ids,
                ids.iter()
                    .copied()
                    .filter(|&id| id != 100)
                    .map(|id| large(id, 2))
                    .collect(),
            )
            .await;
            let ids: Vec<_> = (199..299).collect();
            bodies(
                calls,
                DM,
                &ids,
                ids.iter().map(|&id| large(id, 2)).collect(),
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::More)), "{:?}", result.err());
    f.checkpoint(b"cut").await;
    let mut f = Fixture::open(f.close().await, 43).await;
    assert_eq!(
        f.db.cached_message_ids(USER, DM).unwrap(),
        (101..401).collect::<Vec<_>>()
    );
    assert_eq!(
        f.sql
            .query_row("SELECT max(body_revision) FROM messages", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let result = f
        .step(vec![changed(DM)], async |calls| {
            let ids: Vec<_> = (299..401).chain([REPLY]).collect();
            for chunk in ids.chunks(100) {
                bodies(
                    calls,
                    DM,
                    chunk,
                    chunk
                        .iter()
                        .map(|&id| {
                            if id == REPLY {
                                body(DM, id, 2)
                            } else {
                                large(id, 2)
                            }
                        })
                        .collect(),
                )
                .await;
            }
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    f.checkpoint(b"next").await;
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap().len(), 302);
    assert_eq!(
        f.sql
            .query_row("SELECT min(body_revision) FROM messages", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        f.sql
            .query_row("SELECT count(*) FROM recipient_thread_batches", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    f.close().await;
}

#[tokio::test]
async fn large_thread_repairs_all_batches_or_keeps_the_original_cut() {
    let mut f = Fixture::new().await;
    for start in [100, 400] {
        let replies: Vec<_> = (start..start + 300).map(|id| body(DM, id, 1)).collect();
        f.seed(&replies);
    }
    let chat = f.client.chat(crate::ChatId::User(7)).unwrap();
    let before = chat.local_messages(1).await.unwrap();
    for fail_last in [true, false] {
        let db = f.db.clone();
        let result = f
            .step(vec![changed(DM)], async move |calls| {
                let mut head = listed(DM);
                head.count = 601;
                head.read_inbox_max_id = Some(699);
                head.messages = (100..700)
                    .rev()
                    .chain([REPLY])
                    .map(|id| body(DM, id, 2))
                    .collect();
                list(calls, DM, head).await;
                let ids: Vec<_> = [ROOT].into_iter().chain(100..700).chain([REPLY]).collect();
                for chunk in ids.chunks(100) {
                    let mut rows: Vec<_> = chunk.iter().map(|&id| body(DM, id, 2)).collect();
                    if chunk.contains(&REPLY) {
                        assert_eq!(db.cached_message_ids(USER, DM).unwrap().len(), 600);
                        if fail_last {
                            rows[0].target = target(ROOM);
                        }
                    }
                    bodies(calls, DM, chunk, rows).await;
                }
            })
            .await;
        let after = chat.local_messages(1).await.unwrap();
        if fail_last {
            assert!(result.is_err());
            f.checkpoint(b"cut").await;
            assert_eq!(after.revision, before.revision);
            assert_eq!(after.messages[0].body_revision, Some(1));
        } else {
            assert!(matches!(result, Ok(Step::Done)));
            f.checkpoint(b"next").await;
            assert!(after.revision > before.revision);
            assert_eq!(after.messages[0].body_revision, Some(2));
            assert_eq!(f.db.cached_message_ids(USER, DM).unwrap().len(), 602);
        }
        assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    }
    f.close().await;
}

#[tokio::test]
async fn missing_large_thread_root_withholds_even_unrequested_batches() {
    let mut f = Fixture::new().await;
    let mut cached = vec![body(DM, ROOT, 1)];
    cached.extend((100..310).map(|id| body(DM, id, 1)));
    f.seed(&cached);
    let result = f
        .step(vec![changed(DM)], async |calls| {
            let mut head = listed(DM);
            head.count = 211;
            list(calls, DM, head).await;
            let ids: Vec<_> = [ROOT].into_iter().chain(100..199).collect();
            bodies(calls, DM, &ids, vec![]).await;
        })
        .await;
    assert!(result.is_err());
    assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty());
    f.checkpoint(b"cut").await;
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    f.close().await;
}

#[tokio::test]
async fn thread_summary_cannot_outlive_root_or_marker_visibility() {
    for cause in [
        "remove",
        "withhold",
        "evict",
        "quarantine",
        "reset",
        "wipe",
        "reparent",
    ] {
        for id in [ROOT, REPLY] {
            let mut f = Fixture::new().await;
            let result = f
                .step(vec![changed(DM)], async |calls| {
                    list(calls, DM, listed(DM)).await;
                    bodies(
                        calls,
                        DM,
                        &[ROOT, REPLY],
                        vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
                    )
                    .await;
                })
                .await;
            assert!(matches!(result, Ok(Step::Done)));
            let summary = || {
                f.sql
                    .query_row("SELECT count(*) FROM recipient_threads_v1", [], |r| {
                        r.get::<_, i64>(0)
                    })
                    .unwrap()
            };
            assert_eq!(summary(), 1);
            let pos = f.reader.position(&f.pass).await.unwrap();
            match cause {
                "reparent" => {
                    let mut replacement = body(DM, id, 3);
                    replacement.reply_to = Some(p::MessageReplyHeader {
                        thread_root_id: 777,
                        reply_to_message_id: 777,
                        ..Default::default()
                    });
                    f.seed(&[replacement]);
                }
                "remove" | "withhold" => {
                    let mut ops = tinkle_sdk_storage::CacheOps::default();
                    if cause == "remove" {
                        ops.remove_messages.push((DM.into(), id));
                    } else {
                        ops.body_invalidations.push((DM.into(), id, 3));
                    }
                    let scope = f.db.capture_message_scope(USER, DM).unwrap();
                    f.db.apply_journal_page_with_scope(USER, DM, &ops, 7, &scope)
                        .unwrap();
                }
                "evict" => {
                    f.sql
                        .execute(
                            "DELETE FROM messages WHERE principal=? AND conversation_key=? AND message_id=?",
                            rusqlite::params![USER, DM, id],
                        )
                        .unwrap();
                }
                "quarantine" => {
                    pos.quarantine(&f.db, &[DM.into()], || true).unwrap();
                }
                "reset" => pos
                    .commit(&f.db, Transition::Reset(b"new cut"), || true)
                    .unwrap(),
                "wipe" => f.db.clear_principal(USER).unwrap(),
                _ => unreachable!(),
            }
            assert_eq!(summary(), 0, "{cause} {id}");
            assert_eq!(
                f.db.cached_message_ids(USER, DM).unwrap().contains(&id),
                cause == "reparent"
            );
            f.close().await;
        }
    }
}

#[tokio::test]
async fn unrelated_messages_do_not_consume_the_thread_repair_budget() {
    let mut f = Fixture::new().await;
    for start in [100, 400] {
        let other: Vec<_> = (start..start + 300)
            .map(|id| {
                let mut m = body(DM, id, 1);
                m.reply_to = None;
                m
            })
            .collect();
        f.seed(&other);
    }
    f.seed(&[body(DM, 2, 1)]);
    let result = f
        .step(vec![changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, 2, REPLY],
                vec![body(DM, ROOT, 1), body(DM, 2, 1), body(DM, REPLY, 2)],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    assert_eq!(f.db.cached_message_ids(USER, DM).unwrap().len(), 603);
    f.checkpoint(b"next").await;
    f.close().await;
}

#[tokio::test]
async fn thread_summary_changes_are_observable_without_new_bodies() {
    let mut f = Fixture::new().await;
    f.seed(&[body(DM, ROOT, 1), body(DM, REPLY, 2)]);
    let chat = f.client.chat(crate::ChatId::User(7)).unwrap();
    let before = chat.local_messages(2).await.unwrap();
    let result = f
        .step(vec![changed(DM)], async |calls| {
            list(calls, DM, listed(DM)).await;
            bodies(
                calls,
                DM,
                &[ROOT, REPLY],
                vec![body(DM, ROOT, 1), body(DM, REPLY, 2)],
            )
            .await;
        })
        .await;
    assert!(matches!(result, Ok(Step::Done)));
    let observer = f.client.subscribe_chat_revisions(42).await.unwrap();
    let initial = observer.next().await.unwrap().unwrap().revision;
    assert!(initial > before.revision);
    let update =
        "UPDATE recipient_threads_v1 SET inbox=? WHERE principal=? AND target=? AND root=?";
    f.sql.execute(update, (0, USER, DM, ROOT)).unwrap();
    assert_eq!(chat.local_messages(2).await.unwrap().revision, initial);
    f.sql.execute(update, (REPLY, USER, DM, ROOT)).unwrap();
    let after = chat.local_messages(2).await.unwrap();
    assert!(after.revision > initial);
    assert_eq!(after.messages.len(), 2);
    let notification = timeout(Duration::from_secs(3), observer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(notification.revision, after.revision);
    observer.stop();
    f.checkpoint(b"next").await;
    assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71));
    f.close().await;
}

#[tokio::test]
async fn thread_repair_rolls_back_with_progress_and_reopens_in_acceptance_order() {
    let mut f = Fixture::new().await;
    f.seed(&[body(DM, ROOT, 1)]);
    let chat = f.client.chat(crate::ChatId::User(7)).unwrap();
    let before = chat.local_messages(10).await.unwrap();
    let deployment = f.reader.recipient_deployment().await.unwrap();
    let pass = f.pass.clone();
    let repair = async |calls: &mut Calls| {
        let mut page = listed(DM);
        page.messages.insert(0, body(DM, 6, 2));
        page.read_inbox_max_id = Some(3);
        page.read_outbox_max_id = None;
        list(calls, DM, page).await;
        // The inbox marker is outside the listed page; resolve it in the same lookup.
        bodies(
            calls,
            DM,
            &[ROOT, 6, REPLY, 3],
            vec![
                body(DM, 6, 2),
                body(DM, ROOT, 2),
                body(DM, 3, 1),
                body(DM, REPLY, 2),
            ],
        )
        .await;
    };
    f.sql
        .execute_batch(
            "CREATE TRIGGER fail_progress BEFORE UPDATE OF checkpoint ON recipient_updates_v1
             BEGIN SELECT RAISE(ABORT, 'interrupted checkpoint'); END;",
        )
        .unwrap();
    assert!(f.step(vec![changed(DM)], repair).await.is_err());
    f.checkpoint(b"cut").await;
    let rolled_back = chat.local_messages(10).await.unwrap();
    assert_eq!(rolled_back.revision, before.revision);
    assert_eq!(rolled_back.messages.len(), 1);
    assert_eq!(rolled_back.messages[0].body_revision, Some(1));
    f.sql.execute_batch("DROP TRIGGER fail_progress").unwrap();
    drop(chat);
    assert!(matches!(
        f.step(vec![changed(DM)], repair).await,
        Ok(Step::Done)
    ));
    let dir = f.close().await;

    let path = dir.path().join("threads.sqlite");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(db.load_journal(USER, DM).unwrap(), Some(71));
    let sql = rusqlite::Connection::open(path).unwrap();
    let summary: (i32, Option<i64>, Option<i64>) = sql
        .query_row(
            "SELECT replies,inbox,outbox FROM recipient_threads_v1
             WHERE principal=? AND deployment=? AND target=? AND root=?",
            rusqlite::params![USER, deployment, DM, ROOT],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(summary, (12, Some(3), None));
    let offline = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        Fixture::returning(),
        db,
    );
    offline.set_principal_user_id(42).await;
    let history = offline
        .chat_history_snapshot(42, DM.into(), 10)
        .await
        .unwrap();
    assert!(history.revision > before.revision);
    assert!(history
        .messages
        .iter()
        .map(|m| m.message_id)
        .eq([ROOT, 3, REPLY, 6]));
    assert_eq!(history.messages[0].body_revision, Some(2));
    assert!(!offline.is_connected().await);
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
    let mut page = Page::new(USER.into());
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
