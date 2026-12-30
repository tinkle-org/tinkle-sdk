//! One source, three Returning installations. No socket receives live updates.
use super::*;
use p::update::Change;
use std::path::Path;

#[path = "offline/membership.rs"]
mod membership;

const ROOM: &str = "target:room:7";
const NEW: &str = "target:room:8";
// Deliberately share the numeric ID with ROOM, not its private dialog state.
const DM: &str = "target:user:7";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Original,
    Incoming,
    Personal,
    Removed,
}
use View::*;

fn target(key: &str) -> Option<p::Target> {
    Some(parse_target_key(key).unwrap())
}

fn body(id: i64, revision: i64) -> p::Message {
    p::Message {
        target: target(match id {
            21 => NEW,
            31 => DM,
            _ => ROOM,
        }),
        message_id: id,
        from_id: if id == 31 { 42 } else { 3 },
        accept_seq: Some(id % 10),
        date: Some(prost_types::Timestamp {
            seconds: 100 + id,
            nanos: 0,
        }),
        body_revision: Some(revision),
        message: format!("item {id} version {revision}"),
        media: (id == 12).then(|| p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 912,
                ..Default::default()
            })),
        }),
        ..Default::default()
    }
}

impl View {
    // Explicit visible snapshots in display order, independent of the event reducers.
    fn targets(self) -> &'static [&'static str] {
        match self {
            Original => &[ROOM],
            Incoming | Personal | Removed => &[DM, NEW, ROOM],
        }
    }

    fn history(self, key: &str) -> Vec<p::Message> {
        match (self, key) {
            (Original, NEW | DM) => vec![],
            (_, DM) => vec![body(31, 1)],
            (_, NEW) => vec![body(21, 1)],
            (Original, ROOM) => vec![body(13, 1), body(12, 1), body(11, 1)],
            (Incoming, ROOM) => vec![body(14, 1), body(13, 1), body(12, 1), body(11, 2)],
            (Personal, ROOM) => vec![body(14, 1), body(13, 1), body(11, 2)],
            (Removed, ROOM) => vec![body(14, 1), body(11, 2)],
            _ => panic!("unknown target"),
        }
    }

    fn dialog(self, key: &str) -> p::Dialog {
        let (top_message, read_inbox_max_id, unread_count) = match (self, key) {
            (_, DM) => (31, 0, 0),
            (_, NEW) => (21, 0, 1),
            (Original, ROOM) => (13, 13, 0),
            (Incoming | Personal | Removed, ROOM) => (14, 13, 1),
            _ => panic!("unknown target"),
        };
        let (draft_dialog_id, draft_revision, text) = match (self, key) {
            (Original, ROOM) => (Some(71), Some(1), Some("private draft")),
            (Incoming, ROOM) => (Some(71), Some(2), Some("room revision")),
            (Personal | Removed, ROOM) => (Some(71), Some(3), None),
            (Incoming | Personal, DM) => (Some(72), Some(1), Some("direct draft")),
            (Removed, DM) => (Some(72), Some(2), Some("direct revision")),
            _ => (None, None, None),
        };
        p::Dialog {
            target: target(key),
            top_message,
            read_inbox_max_id,
            read_outbox_max_id: (key == DM).then_some(if self == Incoming { 0 } else { 31 }),
            unread_count,
            unread_mention_count: Some(0),
            unread_reaction_count: Some(0),
            draft_dialog_id,
            draft_revision,
            draft: text.map(|message| p::DraftMessage {
                message: message.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn horizon(self, key: &str) -> i64 {
        match (self, key) {
            (_, NEW | DM) => 1,
            (Original, ROOM) => 3,
            (Incoming, ROOM) => 5,
            (Personal, ROOM) => 6,
            (Removed, ROOM) => 7,
            _ => panic!("unknown target"),
        }
    }

    fn journal(self, key: &str, after: i64) -> Vec<u8> {
        use p::TargetChangeKind::{Deleted, Edited, Revoked};
        let last_accept_seq = self.horizon(key);
        assert!((0..=last_accept_seq).contains(&after));
        let changes = [(5, 11, Edited), (6, 12, Deleted), (7, 13, Revoked)]
            .into_iter()
            .filter(|&(seq, _, _)| after < seq && seq <= last_accept_seq)
            .map(|(accept_seq, message_id, kind)| p::TargetChange {
                accept_seq,
                message_id,
                kind: kind as i32,
                message_revision: Some(2),
                message: (kind == Edited).then(|| body(11, 2)),
                ..Default::default()
            })
            .collect();
        p::ListMessageChangesResponse {
            changes,
            last_accept_seq,
            more_available: Some(false),
        }
        .encode_to_vec()
    }

    fn events(self, from: View) -> Vec<p::Update> {
        let add = |id| {
            Change::MessageAdded(p::MessageAdded {
                message: Some(body(id, 1)),
            })
        };
        let edit = |rev| {
            Change::MessageEdited(p::MessageEdited {
                message: Some(body(11, rev)),
            })
        };
        let draft = |view: View, key| {
            let d = view.dialog(key);
            Change::DraftChanged(p::DraftChanged {
                target: d.target,
                draft_dialog_id: d.draft_dialog_id.unwrap(),
                draft_revision: d.draft_revision.unwrap(),
                draft: d.draft,
            })
        };
        let remove = |ids: &[(i64, i32)]| {
            Change::MessagesRemoved(p::MessagesRemoved {
                target: target(ROOM),
                removals: ids
                    .iter()
                    .map(|&(message_id, scope)| p::MessageRemoval {
                        message_id,
                        scope,
                        message_revision: Some(2),
                    })
                    .collect(),
            })
        };
        let mut changes = Vec::new();
        if from == Original {
            changes.extend([add(14), add(21), add(31), edit(2), add(14), edit(1)]);
            // This is a mixed page: the exact history hint cannot stand in
            // for discovery of the new DM and the private draft changes.
            changes.push(Change::HistoryChanged(p::HistoryChanged {
                target: target(ROOM),
            }));
            changes.extend([draft(Incoming, ROOM), draft(Incoming, DM)]);
        }
        if matches!(self, Personal | Removed) && from != Personal {
            let personal = remove(&[(12, 1)]);
            changes.extend([personal.clone(), personal, add(12), draft(Personal, ROOM)]);
            changes.extend([
                Change::DialogChanged(p::DialogChanged { target: target(DM) }),
                draft(Incoming, ROOM),
            ]);
        }
        if self == Removed {
            let shared = if from == Original {
                remove(&[(12, 1), (13, 2)])
            } else {
                remove(&[(13, 2)])
            };
            changes.extend([shared.clone(), shared, add(12), add(13), edit(1)]);
            changes.extend([draft(Removed, DM), draft(Incoming, DM)]);
        }
        changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect()
    }

    fn check_bodies(self, db: &Storage) {
        let snap = db.capture_search_snapshot(OWNER).unwrap();
        for key in [ROOM, NEW, DM] {
            let expected = self.history(key);
            let rows = db.local_history_candidates(&snap, key, 16).unwrap();
            assert_eq!(rows.len(), expected.len(), "{self:?} {key}");
            for (row, message) in rows.iter().zip(expected) {
                assert_eq!(row.message_id, message.message_id);
                assert!(
                    p::Message::decode(&*row.proto).unwrap() == message,
                    "stale item {}",
                    row.message_id
                );
            }
        }
        for (id, visible) in [
            (12, matches!(self, Original | Incoming)),
            (13, self != Removed),
        ] {
            assert_eq!(
                db.search_reference(&snap, ROOM, id).unwrap().is_some(),
                visible
            );
        }
        assert_eq!(
            db.file_refcount(OWNER, "", 912).unwrap(),
            i64::from(matches!(self, Original | Incoming))
        );
    }

    fn check_settled(self, db: &Storage, deployment: &str) {
        self.check_bodies(db);
        let heads = db.local_dialog_heads(OWNER, 10).unwrap();
        assert_eq!(heads.len(), self.targets().len());
        for (head, &key) in heads.iter().zip(self.targets()) {
            let expected = self.dialog(key);
            assert_eq!(head.target_key, key);
            assert_eq!(head.top_message, expected.top_message);
            assert!(!head.read_state_pending);
            assert!(
                p::Dialog::decode(&*head.proto).unwrap() == expected,
                "dialog mismatch {key}"
            );
            // Positions 1 and 4 survive both removals; neither a personal nor
            // a shared tombstone proves the missing interval.
            let contiguous = !matches!((self, key), (Personal | Removed, ROOM));
            assert_eq!(
                db.history_coverage(OWNER, key).unwrap(),
                contiguous.then_some(true),
                "{self:?} {key}"
            );
            assert_eq!(
                db.load_journal(OWNER, key).unwrap(),
                Some(self.horizon(key))
            );
        }
        assert!(!db.message_repairs_pending(OWNER, deployment).unwrap());
    }

    async fn check_visible(self, client: &Client, db: &Storage, settled: bool) -> Vec<p::Dialog> {
        use crate::local_reads::LocalContent;
        let generation = client.session_generation().unwrap();
        let reader = client.for_session_generation(generation.clone());
        let application = client.transfer_application_fence().unwrap();
        let incarnation = db.cache_principal_incarnation(OWNER).unwrap();
        let close = client.read_scope_closed.subscribe();
        let fence = || {
            reader.check_owner_read(Some(42)).unwrap();
            assert!(client.session_state.active_on(&generation));
            assert_eq!(client.transfer_application_fence().unwrap(), application);
            assert!(!close.has_changed().unwrap());
            let scope = db.capture_dialog_scope(OWNER).unwrap();
            assert_eq!(scope.incarnation(), incarnation);
            scope
        };
        // Independent repair can commit after CaughtUp. Discard the entire
        // observation, never combine heads and bodies from different revisions.
        let (dialogs, histories, own) = timeout(PAGE_TIME, async {
            loop {
                let before = fence();
                let observed = async {
                    let dialogs = client.local_dialogs(42, 10).await?;
                    let mut histories = Vec::new();
                    let mut own = Vec::new();
                    for &key in self.targets() {
                        histories.push(client.local_history(42, key.into(), 16).await?);
                        if let Some(snapshot) =
                            client.local_own_dialog(42, target(key).unwrap()).await?
                        {
                            // The edit basis is installation-local, not comparable.
                            own.push(snapshot.dialog);
                        }
                    }
                    Ok::<_, crate::TinkleError>((dialogs, histories, own))
                }
                .await;
                assert_eq!(
                    client.cloud_sync_status().await == Status::CaughtUp,
                    settled
                );
                let changed = before != fence();
                match observed {
                    Ok(rows) if !changed => return rows,
                    Ok(_) => {}
                    Err(crate::TinkleError::Sync(reason))
                        if changed && reason == "read scope changed" => {}
                    Err(error) => panic!("local observation failed: {error:?}"),
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("local observation did not stabilize");
        if settled {
            assert_eq!(dialogs.len(), self.targets().len());
            assert_eq!(own.len(), dialogs.len());
            for ((dialog, &key), private) in dialogs.iter().zip(self.targets()).zip(&own) {
                assert_eq!(dialog.target_key, key);
                assert_eq!(dialog.top_message, self.dialog(key).top_message);
                assert!(!dialog.read_state_pending);
                assert!(
                    *private == self.dialog(key),
                    "private dialog mismatch {key}"
                );
            }
        } else {
            // A body is readable by target, but cannot create a dialog. The
            // old room head may itself be hidden by a same-page tombstone.
            assert!(dialogs.iter().all(|d| d.target_key == ROOM));
            assert!(own.iter().all(|d| d.target == target(ROOM)));
        }
        for (&key, items) in self.targets().iter().zip(histories) {
            let expected = self.history(key);
            assert_eq!(items.len(), expected.len());
            for (item, source) in items.into_iter().zip(expected) {
                assert_eq!(
                    (item.message_id, item.from_id, item.body_revision),
                    (source.message_id, source.from_id, source.body_revision)
                );
                match item.content {
                    LocalContent::PlainText(text) => {
                        assert!(source.media.is_none() && text == source.message)
                    }
                    LocalContent::NotDisclosed => assert!(source.media.is_some()),
                    LocalContent::PollQuestion(_) => panic!("unexpected poll"),
                }
            }
        }
        own
    }
}

struct Peer {
    handle: u8,
    from: Option<View>,
    view: View,
    filtered: bool,
    delivered: bool,
    observing_page: bool,
    calls: Vec<&'static str>,
    journals: Vec<(&'static str, i64)>,
    histories: Vec<&'static str>,
}

impl Peer {
    fn checkpoint(&self, view: View) -> bytes::Bytes {
        vec![self.handle, view as u8, 0xff].into()
    }

    fn poll(&mut self, body: &[u8]) -> Vec<u8> {
        use p::list_updates_response::Result::*;
        let request = p::ListUpdatesRequest::decode(body).unwrap();
        assert_eq!(request.limit, LIMIT);
        let before = if self.delivered {
            self.checkpoint(self.view)
        } else if self.filtered {
            vec![self.handle, self.view as u8, 0xfe].into()
        } else {
            self.from
                .map_or_else(|| vec![self.handle].into(), |v| self.checkpoint(v))
        };
        assert!(
            request.after_checkpoint == before,
            "wrong installation or resume point"
        );
        let next = p::UpdateState {
            checkpoint: self.checkpoint(self.view),
        };
        let result = match self.from {
            Some(from) if !self.delivered && from != self.view => {
                if !self.filtered {
                    self.filtered = true;
                    Partial(p::UpdateBatch {
                        updates: vec![],
                        next_state: Some(p::UpdateState {
                            checkpoint: vec![self.handle, self.view as u8, 0xfe].into(),
                        }),
                    })
                } else {
                    self.delivered = true;
                    Complete(p::UpdateBatch {
                        updates: self.view.events(from),
                        next_state: Some(next),
                    })
                }
            }
            _ => {
                self.delivered = true;
                CaughtUp(next)
            }
        };
        p::ListUpdatesResponse {
            result: Some(result),
        }
        .encode_to_vec()
    }

    fn reply(&mut self, method: &str, payload: &[u8]) -> Vec<u8> {
        if self.observing_page {
            assert!(
                !matches!(
                    method,
                    rpc::GET_HISTORY | rpc::LIST_MESSAGE_CHANGES | rpc::GET_MESSAGES
                ),
                "replacement read before page observation: {method}"
            );
            if method == rpc::GET_DIALOGS {
                assert!(self.delivered && !self.calls.contains(&rpc::GET_DIALOGS));
            }
        }
        if let Some(bytes) = benefits_tests::empty_inventory_reply(method, payload) {
            return bytes;
        }
        let key = |peer| {
            self.view
                .targets()
                .iter()
                .copied()
                .find(|key| target(key) == peer)
                .unwrap()
        };
        assert!(
            self.calls.len() < 32,
            "unbounded recovery: {:?}",
            self.calls
        );
        match method {
            accountservice::GET_SESSIONS
            | helpservice::GET_CONFIG
            | helpservice::GET_APP_CONFIG => vec![],
            connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(payload).unwrap().sequence,
            }
            .encode_to_vec(),
            GET_UPDATE_STATE => {
                assert!(self.from.is_none() && self.calls.is_empty());
                self.calls.push(GET_UPDATE_STATE);
                p::GetUpdateStateResponse {
                    state: Some(p::UpdateState {
                        checkpoint: vec![self.handle].into(),
                    }),
                }
                .encode_to_vec()
            }
            LIST_UPDATES => {
                self.calls.push(LIST_UPDATES);
                self.poll(payload)
            }
            rpc::GET_DIALOGS => {
                self.calls.push(rpc::GET_DIALOGS);
                let req = p::GetDialogsRequest::decode(payload).unwrap();
                assert_eq!((req.cursor, req.limit), (None, Some(100)));
                let targets = self.view.targets();
                p::GetDialogsResponse {
                    dialogs: targets.iter().map(|k| self.view.dialog(k)).collect(),
                    messages: targets
                        .iter()
                        .map(|k| self.view.history(k).remove(0))
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::LIST_MESSAGE_CHANGES => {
                self.calls.push(rpc::LIST_MESSAGE_CHANGES);
                let req = p::ListMessageChangesRequest::decode(payload).unwrap();
                assert_eq!(req.limit, tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT);
                let target = key(req.target);
                self.journals.push((target, req.after_accept_seq));
                self.view.journal(target, req.after_accept_seq)
            }
            rpc::GET_RECENT_REACTIONS => {
                assert!(payload.is_empty());
                self.calls.push(rpc::GET_RECENT_REACTIONS);
                p::GetRecentReactionsResponse { reactions: vec![] }.encode_to_vec()
            }
            rpc::BATCH_GET_MESSAGE_REACTIONS => {
                self.calls.push(rpc::BATCH_GET_MESSAGE_REACTIONS);
                let req = p::BatchGetMessageReactionsRequest::decode(payload).unwrap();
                let target = key(req.target);
                let current = self.view.history(target);
                let previous = self.from.map(|v| v.history(target)).unwrap_or_default();
                let mut seen = std::collections::HashSet::new();
                assert!((1..=100).contains(&req.message_ids.len()));
                for &id in &req.message_ids {
                    assert!(seen.insert(id));
                    assert!(current.iter().chain(&previous).any(|m| m.message_id == id));
                }
                // Cold discovery can select the previous cache before journal repair.
                // Disclose an explicit empty summary only for still-visible messages.
                p::BatchGetMessageReactionsResponse {
                    reactions: current
                        .into_iter()
                        .filter(|m| seen.contains(&m.message_id))
                        .map(|m| p::MessageReactions {
                            message_id: m.message_id,
                            ..Default::default()
                        })
                        .collect(),
                }
                .encode_to_vec()
            }
            rpc::GET_MESSAGES => {
                self.calls.push(rpc::GET_MESSAGES);
                let req = p::GetMessagesRequest::decode(payload).unwrap();
                assert_eq!(key(req.target), ROOM);
                assert_eq!(req.message_ids, [11]);
                p::GetMessagesResponse {
                    messages: vec![body(11, 2)],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_HISTORY => {
                self.calls.push(rpc::GET_HISTORY);
                let req = p::GetHistoryRequest::decode(payload).unwrap();
                assert_eq!((req.offset_id, req.limit), (None, 100));
                let target = key(req.target);
                self.histories.push(target);
                let messages = self.view.history(target);
                p::GetHistoryResponse {
                    count: messages.len() as i32,
                    messages,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => panic!("unexpected offline recovery RPC: {method}"),
        }
    }
}

async fn replay(
    dir: &Path,
    handle: u8,
    mode: Mode,
    from: Option<View>,
    view: View,
) -> Vec<p::Dialog> {
    let path = dir.join(format!("installation-{handle}.sqlite"));
    let open = || Storage::open(path.to_str().unwrap()).unwrap();
    let db = Arc::new(open());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let c = own_dialog_tests::client(cfg, db.clone(), handle);
    c.set_principal_user_id(42).await;
    let deployment = c.recipient_deployment().await.unwrap();
    if let Some(previous) = from {
        previous.check_settled(&db, &deployment);
    }
    let incremental = mode == Mode::Incremental;
    let covered = incremental && from == Some(Original);
    let peer = Arc::new(Mutex::new(Peer {
        handle,
        from,
        view,
        filtered: false,
        delivered: false,
        observing_page: covered,
        calls: vec![],
        journals: vec![],
        histories: vec![],
    }));
    // Hold the first repair read on a covered restart. A correct final snapshot
    // alone cannot tell whether history masked a missing or stale page effect.
    let repairing = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let log = peer.clone();
    let reached = repairing.clone();
    let resume = release.clone();
    let server = async {
        let mut security = support::server_security();
        security.mode = secure_channel::Mode::Returning;
        security.store = Some(Arc::new(own_dialog_tests::Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let mut peer = log.lock().unwrap();
            let hold =
                covered && r.method == rpc::GET_DIALOGS && !peer.calls.contains(&rpc::GET_DIALOGS);
            let payload = peer.reply(&r.method, &r.payload);
            let gate = hold.then(|| (reached.clone(), resume.clone()));
            async move {
                if let Some((reached, resume)) = gate {
                    reached.notify_one();
                    resume.notified().await;
                }
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Payload(payload)),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (started, host) = timeout(PAGE_TIME, async {
        tokio::join!(c.start_cloud(mode), server)
    })
    .await
    .unwrap();
    started.unwrap();
    let settled = timeout(Duration::from_secs(15), async {
        if covered {
            repairing.notified().await;
            assert_ne!(c.cloud_sync_status().await, Status::CaughtUp);
            let _ = view.check_visible(&c, &db, false).await;
            view.check_bodies(&db);
            let checkpoint = peer.lock().unwrap().checkpoint(view);
            check_position(&path, &checkpoint, Pending::Refresh as i64);
            assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(3));
            assert_eq!(db.load_journal(OWNER, NEW).unwrap(), None);
            assert_eq!(db.load_journal(OWNER, DM).unwrap(), None);
            peer.lock().unwrap().observing_page = false;
            release.notify_one();
        }
        let wait = async || {
            let status = c.subscribe_sync_status(42).await.unwrap();
            while status.next().await.unwrap().unwrap() != Status::CaughtUp {}
        };
        wait().await;
        let dialogs = view.check_visible(&c, &db, true).await;
        if !incremental && matches!(view, Personal | Removed) {
            // The scan discovers dialogs *before* the journal inserts tombstones,
            // retiring list evidence. Require correct rows on the first pass
            // and allow one explicit pass to re-establish list coverage.
            view.check_settled(&db, &deployment);
            c.request_sync(42).await.unwrap();
            wait().await;
        }
        dialogs
    })
    .await;
    release.notify_one();
    c.close().await;
    host.close().await;
    drop(c);
    drop(db);
    let peer = peer.lock().unwrap();
    assert!(
        settled.is_ok(),
        "installation {handle} {view:?}: {:?}",
        peer.calls
    );
    let sql = rusqlite::Connection::open(&path).unwrap();
    if matches!(view, Personal | Removed) {
        let sparse: bool = sql
            .query_row(
                "SELECT terminal AND NOT complete AND covered_oldest IS NULL
             AND oldest=1 AND newest=4 FROM history_pages
             WHERE principal=?1 AND conversation_key=?2 AND anchor=0",
                [OWNER, ROOM],
                |r| r.get(0),
            )
            .unwrap();
        assert!(sparse);
        let withdrawn: i64 = sql
            .query_row(
                "SELECT count(*) FROM participant_pages
             WHERE principal=?1 AND target=?2 AND message_id BETWEEN 12 AND ?3",
                (OWNER, ROOM, if view == Personal { 12 } else { 13 }),
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(withdrawn, 0);
    }
    assert!(
        ready(&sql),
        "unsettled installation {handle} {view:?}: {:?}",
        peer.calls
    );
    // Every changed recipient page here mixes body and private dialog
    // updates. None is eligible for history-only repair. A quiet restart
    // after the sparse page also needs discovery.
    assert!(peer.calls.contains(&rpc::GET_DIALOGS));
    for &key in view.targets() {
        let prior = from
            .filter(|v| v.targets().contains(&key))
            .map_or(0, |v| v.horizon(key));
        assert_eq!(
            peer.journals
                .iter()
                .find(|(target, _)| *target == key)
                .copied(),
            Some((key, prior)),
            "installation {handle} {view:?}"
        );
        assert!(peer.histories.contains(&key), "missing history for {key}");
    }
    if incremental {
        assert!(peer.delivered);
        if covered {
            assert!(
                peer.calls.starts_with(&[LIST_UPDATES, LIST_UPDATES]),
                "{:?}",
                peer.calls
            );
        }
        let committed: bool = sql
            .query_row(
                "SELECT checkpoint=?3 AND pending=0 AND NOT partial FROM recipient_updates_v1
             WHERE principal=?1 AND deployment=?2",
                rusqlite::params![OWNER, deployment, peer.checkpoint(view).as_ref()],
                |r| r.get(0),
            )
            .unwrap();
        assert!(committed);
    } else {
        assert!(!peer.calls.contains(&LIST_UPDATES));
        assert!(!peer.calls.contains(&GET_UPDATE_STATE));
        for method in [
            rpc::GET_DIALOGS,
            rpc::LIST_MESSAGE_CHANGES,
            rpc::GET_HISTORY,
        ] {
            assert!(peer.calls.contains(&method));
        }
    }
    let reopened = open();
    view.check_settled(&reopened, &deployment);
    if peer.calls.contains(&rpc::GET_RECENT_REACTIONS) {
        let recent = reopened.local_recent_reactions(OWNER, &deployment).unwrap();
        assert!(recent.is_some_and(|choices| choices.into_items().is_empty()));
    }
    settled.unwrap()
}

fn check_position(path: &Path, expected: &[u8], pending: i64) {
    let matches: bool = rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT checkpoint=?2 AND pending=?3 AND NOT partial
         FROM recipient_updates_v1 WHERE principal=?1",
            (OWNER, expected, pending),
            |r| r.get(0),
        )
        .unwrap();
    assert!(matches, "wrong recovery boundary");
}

fn ready(sql: &rusqlite::Connection) -> bool {
    sql.query_row(
        "SELECT EXISTS(SELECT 1 FROM dialog_coverage WHERE principal=?1 AND complete AND NOT active)
         AND NOT EXISTS(SELECT 1 FROM cloud_work WHERE principal=?1 AND due>=0)
         AND NOT EXISTS(SELECT 1 FROM recipient_round_v1 WHERE principal=?1)
         AND NOT EXISTS(SELECT 1 FROM recipient_targets_v1 WHERE principal=?1)
         AND NOT EXISTS(SELECT 1 FROM recipient_history_scans_v1 WHERE principal=?1 AND pending<>0)
         AND NOT EXISTS(SELECT 1 FROM recipient_thread_work WHERE principal=?1)
         AND NOT EXISTS(SELECT 1 FROM recipient_account_work_v1 WHERE principal=?1)
         AND NOT EXISTS(SELECT 1 FROM recipient_updates_v1 WHERE principal=?1
             AND (pending<>0 OR partial OR sessions OR actions OR config))",
        [OWNER],
        |r| r.get(0),
    ).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scan_and_independent_checkpoints_recover_missed_room_edits_and_removals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let scan = |from, view| Box::pin(replay(path, 7, Mode::Scan, from, view));
    let frequent = |from, view| Box::pin(replay(path, 8, Mode::Incremental, from, view));
    let offline = |from, view| Box::pin(replay(path, 9, Mode::Incremental, from, view));
    let (oracle, first, second) = tokio::join!(
        scan(None, Original),
        frequent(None, Original),
        offline(None, Original)
    );
    assert!(oracle == first && oracle == second);
    let (oracle, first) = tokio::join!(
        scan(Some(Original), Incoming),
        frequent(Some(Original), Incoming)
    );
    assert!(oracle == first);
    let (oracle, first) = tokio::join!(
        scan(Some(Incoming), Personal),
        frequent(Some(Incoming), Personal)
    );
    assert!(oracle == first);
    // The third installation still holds the original photo and both removed bodies.
    let (oracle, first, second) = tokio::join!(
        scan(Some(Personal), Removed),
        frequent(Some(Personal), Removed),
        offline(Some(Original), Removed)
    );
    assert!(oracle == first && oracle == second);
    let (first, second) = tokio::join!(
        frequent(Some(Removed), Removed),
        offline(Some(Removed), Removed)
    );
    assert!(oracle == first && oracle == second);
}
