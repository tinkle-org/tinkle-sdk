// A real protected installation in the scratch executable. Only the peer
// supplies pages. Checks below read through the client or a second connection.
mod application {
    use super::*;
    use crate::client::cloud::fixture_change as change;
    use rpc::{
        callsservice as calls, messagesservice as messages, socialservice as social,
        updatesservice as updates,
    };

    const USER: &str = "user:42";
    const ROOM: &str = "target:room:7";

    fn target() -> Option<p::Target> {
        Some(crate::client::parse_target_key(ROOM).unwrap())
    }

    fn body(id: i64, revision: i64) -> p::Message {
        let mut m = match id {
            1 => {
                let Change::MessageReactionsChanged(v) = change(7) else {
                    unreachable!()
                };
                v.message.unwrap()
            }
            2 => {
                let Change::PollChanged(v) = change(8) else {
                    unreachable!()
                };
                v.message.unwrap()
            }
            _ => p::Message {
                target: target(),
                message_id: id,
                from_id: PEER,
                message: format!("item {id} version {revision}"),
                media: (id == 12).then(|| p::Media {
                    media: Some(p::media::Media::Photo(p::Photo {
                        file_id: 912,
                        ..Default::default()
                    })),
                }),
                ..Default::default()
            },
        };
        m.accept_seq = Some(if id < 10 { id } else { id - 8 });
        m.body_revision = Some(revision);
        m.date = Some(prost_types::Timestamp {
            seconds: 100 + id,
            nanos: 0,
        });
        m
    }

    fn added(id: i64) -> Change {
        Change::MessageAdded(p::MessageAdded {
            message: Some(body(id, 1)),
        })
    }

    fn contents() -> Vec<Change> {
        vec![
            added(11),
            added(12),
            added(12),
            Change::MessageEdited(p::MessageEdited {
                message: Some(body(11, 2)),
            }),
            Change::MessageReactionsChanged(p::MessageReactionsChanged {
                message: Some(body(1, 2)),
            }),
            Change::PollChanged(p::PollChanged {
                message: Some(body(2, 2)),
            }),
            Change::MessagesRemoved(p::MessagesRemoved {
                target: target(),
                removals: vec![p::MessageRemoval {
                    message_id: 13,
                    scope: 2,
                    message_revision: Some(2),
                }],
            }),
            change(11),
        ]
    }

    fn visible() -> Vec<p::Message> {
        vec![body(12, 1), body(11, 2), body(2, 2), body(1, 2)]
    }

    struct Source {
        member: bool,
        daily: p::Daily,
        post: p::Post,
        reads: Vec<String>,
        room_repair: Vec<String>,
        hold_call: Option<&'static str>,
        settled: std::collections::BTreeSet<u32>,
    }

    impl Source {
        fn new() -> Self {
            let Change::DailyChanged(item) = change(67) else {
                unreachable!()
            };
            let Change::PostChanged(row) = change(71) else {
                unreachable!()
            };
            let mut daily = item.daily.unwrap();
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64;
            daily.published_at.as_mut().unwrap().seconds = now - 60;
            daily.expires_at.as_mut().unwrap().seconds = now - 60 + 86400;
            Self {
                member: false,
                daily,
                post: row.post.unwrap(),
                reads: Vec::new(),
                room_repair: Vec::new(),
                hold_call: None,
                settled: Default::default(),
            }
        }

        fn publications(&self) -> Vec<Change> {
            vec![
                change(70),
                Change::DailyChanged(p::DailyChanged {
                    daily: Some(self.daily.clone()),
                }),
                change(69),
                change(71),
                change(73),
            ]
        }

        fn answer(&self, method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
            Some(match method {
                messages::GET_DIALOGS => {
                    let q = p::GetDialogsRequest::decode(bytes).unwrap();
                    assert_eq!((q.limit, q.cursor), (Some(100), None));
                    if !self.member {
                        return Some(Vec::new());
                    }
                    p::GetDialogsResponse {
                        dialogs: vec![p::Dialog {
                            target: target(),
                            top_message: 12,
                            read_inbox_max_id: 12,
                            unread_mention_count: Some(0),
                            unread_reaction_count: Some(0),
                            ..Default::default()
                        }],
                        messages: vec![body(12, 1)],
                        chats: vec![p::Chat {
                            chat_id: 7,
                            chat_type: p::ChatType::Group as i32,
                            title: "Room".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::GET_MESSAGES => {
                    let q = p::GetMessagesRequest::decode(bytes).unwrap();
                    assert!(
                        q.target == target()
                            && !q.message_ids.is_empty()
                            && q.message_ids.len() <= 100
                    );
                    p::GetMessagesResponse {
                        messages: visible()
                            .into_iter()
                            .filter(|m| self.member && q.message_ids.contains(&m.message_id))
                            .collect(),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::LIST_THREAD_MESSAGES => {
                    let q = p::ListThreadMessagesRequest::decode(bytes).unwrap();
                    assert!(q.target == target() && q.message_id == 1 && q.offset_id.is_none());
                    p::ListThreadMessagesResponse {
                        read_inbox_max_id: Some(0),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::LIST_MESSAGE_REACTIONS => {
                    let q = p::ListMessageReactionsRequest::decode(bytes).unwrap();
                    assert!(q.target == target() && q.message_id == 1 && q.offset.is_none());
                    let mut rows = vec![];
                    for peer_id in [OWNER, PEER] {
                        for r in body(1, 2).reactions.unwrap().results {
                            rows.push(p::PeerReaction {
                                peer_id,
                                reaction: r.reaction,
                                ..Default::default()
                            });
                        }
                    }
                    p::ListMessageReactionsResponse {
                        count: rows.len() as i32,
                        reactions: rows,
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::BATCH_GET_MESSAGE_REACTIONS => {
                    let q = p::BatchGetMessageReactionsRequest::decode(bytes).unwrap();
                    assert!(q.target == target() && (1..=100).contains(&q.message_ids.len()));
                    p::BatchGetMessageReactionsResponse {
                        reactions: visible()
                            .into_iter()
                            .filter(|m| self.member && q.message_ids.contains(&m.message_id))
                            .map(|m| {
                                m.reactions.unwrap_or(p::MessageReactions {
                                    message_id: m.message_id,
                                    ..Default::default()
                                })
                            })
                            .collect(),
                    }
                    .encode_to_vec()
                }
                messages::GET_POLL_RESULTS => {
                    let q = p::GetPollResultsRequest::decode(bytes).unwrap();
                    assert!(q.target == target() && q.message_id == 2);
                    p::GetPollResultsResponse {
                        message: Some(body(2, 2)),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::GET_UNREAD_MENTIONS
                | messages::GET_UNREAD_REACTIONS
                | messages::GET_ROOM_ONLINE_COUNT
                | messages::GET_RECENT_REACTIONS => Vec::new(),
                messages::GET_HISTORY => {
                    let req = p::GetHistoryRequest::decode(bytes).unwrap();
                    assert!(
                        req.target == target()
                            && (req.limit == 100 || !self.member && req.limit == 1)
                    );
                    let messages = if self.member { visible() } else { vec![] };
                    p::GetHistoryResponse {
                        count: messages.len() as i32,
                        messages,
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                messages::LIST_MESSAGE_CHANGES => {
                    let q = p::ListMessageChangesRequest::decode(bytes).unwrap();
                    assert!(q.target == target() && matches!(q.after_accept_seq, 0 | 7));
                    p::ListMessageChangesResponse {
                        last_accept_seq: 7,
                        more_available: Some(false),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                social::BATCH_GET_DAILY_AVAILABILITY => {
                    let q = p::BatchGetDailyAvailabilityRequest::decode(bytes).unwrap();
                    assert_eq!(q.user_ids, [8]);
                    p::BatchGetDailyAvailabilityResponse {
                        availability: vec![p::DailyAvailability {
                            user_id: 8,
                            has_active_dailies: true,
                            has_unseen_dailies: false,
                            next_expiry_at: self.daily.expires_at,
                        }],
                    }
                    .encode_to_vec()
                }
                social::GET_DAILY => {
                    assert_eq!(p::GetDailyRequest::decode(bytes).unwrap().daily_id, 7);
                    p::GetDailyResponse {
                        daily: Some(self.daily.clone()),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                social::GET_POST => {
                    assert_eq!(p::GetPostRequest::decode(bytes).unwrap().post_id, 7);
                    p::GetPostResponse {
                        post: Some(self.post.clone()),
                    }
                    .encode_to_vec()
                }
                _ => return None,
            })
        }
    }

    struct Run {
        client: Client,
        host: HostHandle,
        sql: rusqlite::Connection,
        gate: Gateway,
        source: Arc<Mutex<Source>>,
        relay: tokio::task::JoinHandle<()>,
        held: mpsc::UnboundedReceiver<oneshot::Sender<Option<Vec<u8>>>>,
    }

    impl Run {
        async fn open(
            path: &str,
            store: Arc<Active>,
            source: Arc<Mutex<Source>>,
            fresh: bool,
        ) -> Self {
            let run = Self::launch(path, store, source, fresh, !fresh).await;
            run.settled(if fresh { b"cut" } else { b"replacement" })
                .await;
            assert_eq!(run.gate.plan.lock().unwrap().cuts, usize::from(fresh));
            run
        }

        async fn launch(
            path: &str,
            store: Arc<Active>,
            source: Arc<Mutex<Source>>,
            fresh: bool,
            building: bool,
        ) -> Self {
            let gate = Gateway::new();
            // Never credit pre-reset reads to the replacement build.
            source.lock().unwrap().reads.clear();
            let next = gate.intercept.clone();
            let (proxy, mut calls): (Intercept, _) = mpsc::unbounded_channel();
            let (hold, held) = mpsc::unbounded_channel();
            let state = source.clone();
            let file = path.to_owned();
            let relay = tokio::spawn(async move {
                let mut rebuilding = false;
                let mut room_cut = None;
                while let Some((req, reply)) = calls.recv().await {
                    let method = req.method.as_str();
                    state.lock().unwrap().reads.push(req.method.clone());
                    // The foreground projection also maintains these lists. Count
                    // only reads made before the recipient checkpoint advances.
                    if let Some(db) = &room_cut {
                        if progress(db).0 == b"receipts" {
                            state.lock().unwrap().room_repair.push(req.method.clone());
                        } else {
                            room_cut = None;
                        }
                    }
                    if method == updates::LIST_UPDATES {
                        let (tx, rx) = oneshot::channel();
                        assert!(next.send((req, tx)).is_ok());
                        let payload = rx.await.unwrap().unwrap();
                        match p::ListUpdatesResponse::decode(payload.as_slice())
                            .unwrap()
                            .result
                            .unwrap()
                        {
                            Page::Complete(batch) => {
                                if batch
                                    .next_state
                                    .as_ref()
                                    .is_some_and(|s| s.checkpoint.as_ref() == b"rooms")
                                {
                                    room_cut = Some(rusqlite::Connection::open(&file).unwrap());
                                }
                                let mut current = state.lock().unwrap();
                                for u in batch.updates {
                                    match u.change {
                                        Some(Change::MessageAdded(m))
                                            if m.message
                                                .as_ref()
                                                .is_some_and(|m| m.message_id == 12) =>
                                        {
                                            current.member = true
                                        }
                                        Some(Change::ConversationAccessChanged(_)) => {
                                            current.member = false
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            Page::ResetRequired(_) => rebuilding = true,
                            _ => {}
                        }
                        let _ = reply.send(Some(payload));
                    } else if method == messages::GET_DIALOGS && rebuilding {
                        assert!(hold.send(reply).is_ok());
                        rebuilding = false;
                    } else if state.lock().unwrap().hold_call == Some(method)
                        && (method != calls::LIST_GROUP_CALL_INVITATIONS
                            || saved_call_pair(&rusqlite::Connection::open(&file).unwrap()))
                    {
                        state.lock().unwrap().hold_call = None;
                        assert!(call_reads::answer(method, &req.payload).is_some());
                        assert!(hold.send(reply).is_ok());
                    } else {
                        let bytes = &req.payload;
                        let value = state
                            .lock()
                            .unwrap()
                            .answer(method, bytes)
                            .or_else(|| private_reads::answer(method, bytes))
                            .or_else(|| call_reads::answer(method, bytes))
                            .or_else(|| catalog_reads::answer(method, bytes))
                            .or_else(|| room_reads::answer(method, bytes))
                            .or_else(|| visual_reads::answer(method, bytes))
                            .or_else(|| sender_reads::answer(method, bytes));
                        if value.is_some() {
                            let _ = reply.send(value);
                        } else {
                            assert!(next.send((req, reply)).is_ok());
                        }
                    }
                }
            });
            let (client, host, _) = restore_intercepted(path, store, false, Some(proxy)).await;
            let review_state = client.subscribe_session_state().await.unwrap();
            review(&review_state).await;
            review_state.stop();
            let sql = rusqlite::Connection::open(path).unwrap();
            if building {
                assert_eq!(progress(&sql).1, 1);
                assert!(client
                    .local_history(OWNER, ROOM.into(), 16)
                    .await
                    .unwrap()
                    .is_empty());
                assert!(!client.committed_sync_enabled());
            }
            client
                .start_cloud(Mode::protected_fixture(&client, fresh, None))
                .await
                .unwrap();
            Self {
                client,
                host,
                sql,
                gate,
                source,
                relay,
                held,
            }
        }

        fn reads(&self) -> Vec<String> {
            self.source.lock().unwrap().reads.clone()
        }

        async fn settled(&self, token: &[u8]) {
            let wait = timeout(DEADLINE, async {
                loop {
                    if self.client.cloud_sync_status().await == CloudSyncStatus::CaughtUp
                        && progress(&self.sql) == (token.to_vec(), 0, 0)
                        && self
                            .sql
                            .query_row("SELECT partial=0 FROM recipient_updates_v1", [], |r| {
                                r.get::<_, bool>(0)
                            })
                            .unwrap()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            if wait.is_err() {
                let (cut, pending, work) = progress(&self.sql);
                let reads = self.reads();
                let methods: Vec<_> = reads
                    .iter()
                    .rev()
                    .take(18)
                    .map(|m| m.rsplit('/').next().unwrap())
                    .collect();
                eprintln!("unsettled: applied={}, pending={pending}, account work={work}, status={:?}, latest methods={methods:?}",cut==token,self.client.cloud_sync_status().await);
                panic!("worker settlement timed out");
            }
            caught_up(&self.client, &self.sql, token).await;
            assert!(!self.relay.is_finished());
        }

        async fn apply(&self, changes: Vec<Change>, token: &[u8]) {
            assert!((1..=32).contains(&changes.len()));
            let batch = tags(&changes);
            self.gate
                .page(&self.client, complete(changes, token), &[])
                .await;
            self.settled(token).await;
            self.source.lock().unwrap().settled.extend(batch);
        }

        async fn refuse(&self, tag: u32) {
            let before = progress(&self.sql);
            let calls = self.gate.plan.lock().unwrap().polls.len();
            // One independently authorized body must not escape a blocked page.
            self.gate
                .page(
                    &self.client,
                    complete(vec![added(14), change(tag)], b"blocked"),
                    &[],
                )
                .await;
            until(async || {
                self.gate.plan.lock().unwrap().polls.len() > calls
                    && self.client.cloud_sync_status().await == CloudSyncStatus::Failed
            })
            .await;
            assert_eq!(progress(&self.sql), before);
            assert!(!self
                .client
                .sqlite_storage()
                .unwrap()
                .cached_message_ids(USER, ROOM)
                .unwrap()
                .contains(&14));
            let mut plan = self.gate.plan.lock().unwrap();
            assert_eq!(plan.polls.last(), Some(&before.0));
            // Correct the offered data at the unchanged position, never
            // pretend the client accepted a blocked continuation.
            assert!(
                matches!(plan.pages.pop_front(),Some(Page::Complete(b)) if b.next_state.as_ref().unwrap().checkpoint.as_ref()==b"blocked")
            );
            assert!(plan.pages.is_empty());
        }

        async fn visible(&self) {
            // A concurrent display commit can replace the local read proof.
            // Never cross an account, socket or recipient checkpoint to retry.
            let history = local_read(&self.client, &self.sql, "read scope changed", async || {
                self.client.local_history(OWNER, ROOM.into(), 16).await
            })
            .await;
            assert_eq!(
                history.iter().map(|m| m.message_id).collect::<Vec<_>>(),
                [12, 11, 2, 1]
            );
            let db = self.client.sqlite_storage().unwrap();
            assert_eq!(db.list_message_files(USER, ROOM, 12).unwrap().len(), 1);
            assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(7));
            assert_eq!(db.history_coverage(USER, ROOM).unwrap(), Some(true));
            let snap = db.capture_search_snapshot(USER).unwrap();
            for (row, current) in db
                .local_history_candidates(&snap, ROOM, 16)
                .unwrap()
                .iter()
                .zip(visible())
            {
                assert!(p::Message::decode(row.proto.as_slice()).unwrap() == current);
            }
        }

        async fn stop(self) {
            self.client.stop().await;
            self.host.close().await;
            Self::assert_read_only(&self.source.lock().unwrap().reads);
            assert!(!self.gate.task.is_finished());
            self.relay.abort();
            if let Err(error) = self.relay.await {
                assert!(error.is_cancelled());
            }
        }

        fn assert_read_only(reads: &[String]) {
            assert!(reads.iter().all(|m| {
                let name = m.rsplit('/').next().unwrap();
                name.starts_with("Get")
                    || name.starts_with("BatchGet")
                    || name.starts_with("List")
                    || name == "CanMessageMe"
                    || name == "KeepAlive"
            }));
        }
    }

    // Page and live negatives retire exactly the same private family. A
    // withdrawal is not a deletion of direct call 7 or of comparison evidence.
    fn withdrawn(sql: &rusqlite::Connection) {
        assert!(sql
            .query_row(
                "SELECT count(*)=8 AND count(value)=2 AND
             count(value) FILTER(WHERE family IN (2,4))=0 AND
             count(*) FILTER(WHERE family=2 AND parent=7 AND kind=1 AND revision=?1)=1 AND
             count(*) FILTER(WHERE family=1 AND parent=7 AND value=4 AND revision=?2)=1 AND
             count(*) FILTER(WHERE family=3 AND value=1)=1
             FROM recipient_calls_v1 WHERE principal='user:42'",
                (5u64.to_be_bytes(), 4u64.to_be_bytes()),
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
    }

    // The independent foreground inbox can refresh before the reset's
    // private call traversal. Only hold a read after both selectors commit.
    fn saved_call_pair(db: &rusqlite::Connection) -> bool {
        db.table_exists(None, "recipient_call_chunks_v1").unwrap()
            && db
                .query_row(
                    "SELECT count(*)=2 FROM recipient_call_chunks_v1
                     WHERE principal='user:42' AND family IN (1,2) AND parent=7 AND kind=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
    }

    pub(super) async fn live_call_recovery() {
        for building in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("call-access.sqlite");
            let path = path.to_str().unwrap();
            let store = Active::fixture();
            let source = Arc::new(Mutex::new(Source::new()));
            let mut run = Run::open(path, store.clone(), source.clone(), true).await;
            run.apply(call_reads::changes(), b"private-call").await;
            call_reads::verify(&run.client, &run.sql, &run.reads()).await;
            let chunk = |db: &rusqlite::Connection, family: i64| {
                db.query_row(
                "SELECT count(*) FROM recipient_call_chunks_v1 WHERE family=? AND parent=7 AND kind=1",
                [family],|r| r.get::<_,i64>(0)).unwrap()
            };
            let blocked = if building {
                source.lock().unwrap().hold_call = Some(calls::LIST_GROUP_CALL_INVITATIONS);
                run.gate
                    .page(
                        &run.client,
                        Page::ResetRequired(p::UpdateResetRequired {
                            baseline: Some(state(b"rebuild-call")),
                        }),
                        &[],
                    )
                    .await;
                let dialogs = timeout(DEADLINE, run.held.recv()).await.unwrap().unwrap();
                dialogs.send(Some(vec![])).unwrap();
                let inbox = timeout(DEADLINE, run.held.recv()).await.unwrap().unwrap();
                assert_eq!((chunk(&run.sql, 1), chunk(&run.sql, 2)), (1, 1));
                run.sql
                    .execute_batch(
                        "CREATE TRIGGER hold_private BEFORE DELETE ON recipient_call_chunks_v1
                    WHEN OLD.family=2 BEGIN SELECT RAISE(ABORT,'chunk busy'); END;",
                    )
                    .unwrap();
                Some(inbox)
            } else {
                run.sql
                    .execute_batch(
                        "CREATE TRIGGER hold_private BEFORE UPDATE ON recipient_calls_v1
                    WHEN OLD.family=2 BEGIN SELECT RAISE(ABORT,'private busy'); END;",
                    )
                    .unwrap();
                None
            };
            let token = if building {
                b"rebuild-call".as_slice()
            } else {
                b"private-call"
            };
            let old = run.client.session_generation().unwrap();
            assert!(!old.call_visibility.access.pending());
            run.host
                .host
                .notify(
                    prost_types::Any {
                        type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                        value: p::Update {
                            change: Some(change(66)),
                        }
                        .encode_to_vec(),
                    }
                    .encode_to_vec(),
                )
                .await
                .unwrap();
            until(async || old.call_visibility.access.pending()).await;
            // Both notifications pass through one ordered pump. Reaching the
            // second (which cannot queue access withdrawal) means the first
            // SQLite attempt has returned, not just that it was scheduled.
            let following = old
                .call_visibility
                .watch(crate::call_updates::Scope::Shares(
                    p::call_reference::Kind::GroupCallId(7),
                ));
            following.check().unwrap();
            run.host
                .host
                .notify(
                    prost_types::Any {
                        type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                        value: p::Update {
                            change: Some(change(64)),
                        }
                        .encode_to_vec(),
                    }
                    .encode_to_vec(),
                )
                .await
                .unwrap();
            until(async || following.check().is_err()).await;
            assert!(old.call_visibility.access.pending());
            assert_ne!(
                run.client.cloud_sync_status().await,
                CloudSyncStatus::CaughtUp
            );
            assert_eq!(progress(&run.sql).0, token);
            drop(old);
            run.stop().await;
            if let Some(inbox) = blocked {
                let _ = inbox.send(Some(vec![]));
            }
            if building {
                source.lock().unwrap().hold_call = Some(calls::GET_GROUP_CALL);
            }
            let mut next = Run::launch(path, store, source, false, building).await;
            until(async || next.client.cloud_sync_status().await == CloudSyncStatus::Failed).await;
            assert_eq!(progress(&next.sql).0, token);
            assert!(next.gate.plan.lock().unwrap().polls.is_empty());
            assert_eq!(next.gate.plan.lock().unwrap().cuts, 0);
            next.sql.execute_batch("DROP TRIGGER hold_private").unwrap();
            // The failed write is its own demand. No screen wake or second
            // notification should be needed once the writer is available.
            if building {
                let fresh = timeout(DEADLINE, next.held.recv()).await.unwrap().unwrap();
                assert_eq!((chunk(&next.sql, 1), chunk(&next.sql, 2)), (1, 0));
                assert_eq!(progress(&next.sql).1, 1);
                assert!(next
                    .sql
                    .query_row("SELECT count(value)=0 FROM recipient_calls_v1", [], |r| {
                        r.get::<_, bool>(0)
                    })
                    .unwrap());
                assert!(next.gate.plan.lock().unwrap().polls.is_empty());
                assert_ne!(
                    next.client.cloud_sync_status().await,
                    CloudSyncStatus::CaughtUp
                );
                fresh
                    .send(call_reads::answer(
                        calls::GET_GROUP_CALL,
                        &p::GetGroupCallRequest { group_call_id: 7 }.encode_to_vec(),
                    ))
                    .unwrap();
            }
            next.settled(token).await;
            assert_eq!(next.gate.plan.lock().unwrap().polls.first().unwrap(), token);
            let later = next.reads();
            assert!(!later.iter().any(|m| m == calls::GET_CALL));
            assert_eq!(
                later
                    .iter()
                    .filter(|m| m.as_str() == calls::GET_GROUP_CALL)
                    .count(),
                usize::from(building)
            );
            if building {
                // This group is scheduled, not live. Its old roster and
                // presentation observations must not be released from scratch.
                assert!(later
                    .iter()
                    .any(|m| m == calls::LIST_GROUP_CALL_INVITATIONS));
                assert!(!later.iter().any(|m| matches!(
                    m.as_str(),
                    calls::LIST_GROUP_CALL_PARTICIPANTS | calls::LIST_CALL_PRESENTATIONS
                )));
                assert!(next
                    .sql
                    .query_row(
                        "SELECT count(*)=8 AND count(value)=6 AND
                     count(*) FILTER(WHERE family=2 AND kind IN (2,5) AND value IS NULL)=2 AND
                     count(*) FILTER(WHERE family=1 AND parent=7 AND value=4)=1 AND
                     count(*) FILTER(WHERE family=2 AND parent=7 AND kind=1 AND value=1)=1 AND
                     count(*) FILTER(WHERE family=2 AND kind=3 AND value=3)=1 AND
                     count(*) FILTER(WHERE family=4 AND value=0)=1
                     FROM recipient_calls_v1 WHERE principal='user:42'",
                        [],
                        |r| r.get::<_, bool>(0)
                    )
                    .unwrap());
                assert_eq!((chunk(&next.sql, 1), chunk(&next.sql, 2)), (0, 0));
            } else {
                withdrawn(&next.sql);
            }
            next.stop().await;
        }
    }

    pub(super) async fn exercise() -> std::collections::BTreeSet<u32> {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("worker.sqlite");
        let path = file.to_str().unwrap();
        let source = Arc::new(Mutex::new(Source::new()));
        let store = Active::fixture();
        let mut run = Run::open(path, store.clone(), source.clone(), true).await;
        {
            let mut plan = run.gate.plan.lock().unwrap();
            plan.pages.push_back(Page::Partial(p::UpdateBatch {
                updates: vec![],
                next_state: Some(state(b"filtered")),
            }));
        }
        run.apply(contents(), b"messages").await;
        assert!(run
            .gate
            .plan
            .lock()
            .unwrap()
            .polls
            .iter()
            .any(|p| p == b"filtered"));
        run.visible().await;
        run.apply(
            [4, 6, 9, 12, 14, 16, 17, 18, 19].map(change).into(),
            b"conversation",
        )
        .await;
        run.visible().await;
        for method in [
            messages::GET_MESSAGES,
            messages::LIST_THREAD_MESSAGES,
            messages::GET_UNREAD_MENTIONS,
            messages::GET_UNREAD_REACTIONS,
            messages::GET_RECENT_REACTIONS,
        ] {
            assert!(run.reads().iter().any(|m| m == method));
        }
        sender_reads::prepare(&run.client).await;
        run.apply(sender_reads::changes(), b"receipts").await;
        sender_reads::verify(&run.client, &run.sql, &run.reads()).await;
        run.apply(room_reads::changes(), b"rooms").await;
        room_reads::verify(&run.client, &run.sql, &run.reads()).await;
        room_reads::verify_repair_counts(&source.lock().unwrap().room_repair);
        run.apply(catalog_reads::changes(), b"catalog").await;
        catalog_reads::verify(&run.client, &run.sql, &run.reads()).await;
        run.apply(private_reads::changes(), b"private").await;
        private_reads::verify(&run.client, &run.sql, &run.reads()).await;
        run.apply(call_reads::changes(), b"calls").await;
        call_reads::verify(&run.client, &run.sql, &run.reads()).await;
        let publications = source.lock().unwrap().publications();
        run.apply(publications, b"social").await;
        assert!(run.sql.query_row(
            "SELECT count(*)=2 AND max(seen)=1 AND max(liked)=1 FROM publication_views_v1 WHERE kind IN (1,2) AND session IS NOT NULL",
            [],|r|r.get::<_,bool>(0)).unwrap());
        run.apply(vec![change(46), change(54), change(56)], b"recheck")
            .await;
        visual_reads::prepare(&run.client).await;
        run.apply(visual_reads::changes(), b"visual").await;
        visual_reads::verify(&run.client, &run.sql, &run.reads()).await;
        for tag in [41, 42, 43, 44, 52, 53, 55, 58, 59] {
            run.refuse(tag).await;
        }
        run.apply(
            vec![
                change(68),
                change(72),
                change(66),
                Change::ChatRemoved(p::ChatRemoved { chat_id: 82 }),
            ],
            b"withdraw",
        )
        .await;
        withdrawn(&run.sql);
        assert!(run
            .client
            .sqlite_storage()
            .unwrap()
            .get_chat(USER, 82)
            .unwrap()
            .is_none());
        assert!(run.sql.query_row(
            "SELECT count(*)=2 FROM publication_views_v1 WHERE kind IN (1,2) AND session IS NULL AND removed=?",
            [3u64.to_be_bytes()],|r|r.get::<_,bool>(0)).unwrap());
        run.visible().await;
        let prior = run
            .client
            .sqlite_storage()
            .unwrap()
            .capture_dialog_scope(USER)
            .unwrap();
        run.gate
            .page(
                &run.client,
                Page::ResetRequired(p::UpdateResetRequired {
                    baseline: Some(state(b"replacement")),
                }),
                &[],
            )
            .await;
        let held = timeout(DEADLINE, run.held.recv()).await.unwrap().unwrap();
        {
            let db = run.client.sqlite_storage().unwrap();
            let cut = progress(&run.sql);
            assert_eq!((cut.0, cut.1), (b"replacement".to_vec(), 1));
            assert!(prior != db.capture_dialog_scope(USER).unwrap());
            assert!(db.list_message_files(USER, ROOM, 12).unwrap().is_empty());
            assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(7));
            assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty());
            assert!(run.sql.query_row(
                "SELECT EXISTS(SELECT 1 FROM message_tombstones WHERE principal=? AND conversation_key=? AND message_id=13)",
                (USER,ROOM),|r|r.get::<_,bool>(0)).unwrap());
            assert_ne!(
                run.client.cloud_sync_status().await,
                CloudSyncStatus::CaughtUp
            );
            assert!(run
                .gate
                .plan
                .lock()
                .unwrap()
                .polls
                .iter()
                .all(|p| p != b"replacement"));
            sender_reads::verify(&run.client, &run.sql, &[]).await;
            visual_reads::verify(&run.client, &run.sql, &[]).await;
        }
        run.stop().await;
        let _ = held.send(Some(vec![]));
        let run = Run::open(path, store, source.clone(), false).await;
        run.visible().await;
        sender_reads::verify(&run.client, &run.sql, &[]).await;
        visual_reads::verify(&run.client, &run.sql, &[]).await;
        private_reads::verify(&run.client, &run.sql, &run.reads()).await;
        run.apply(vec![change(27), change(15)], b"lost").await;
        let withdrawn = local_read(&run.client, &run.sql, "read scope changed", async || {
            run.client.local_history(OWNER, ROOM.into(), 16).await
        })
        .await;
        assert!(withdrawn.is_empty());
        assert!(run
            .client
            .sqlite_storage()
            .unwrap()
            .list_message_files(USER, ROOM, 12)
            .unwrap()
            .is_empty());
        run.stop().await;
        let settled = source.lock().unwrap().settled.clone();
        settled
    }
}
