//! Actual encrypted recipient RPCs, read owners and supervisor status; no repaired-row seeding.
//! Nested in account_overflow solely to reuse its protected restore/populate fixture.
use super::*;
use crate::CloudSyncStatus;
use p::{list_updates_response::Result as Page, update::Change};
use std::{collections::VecDeque, sync::Mutex, time::Duration};
use tokio::sync::{mpsc, oneshot};

#[path = "worker_denial_tests.rs"]
mod denial;

const DEADLINE: Duration = Duration::from_secs(15);
const DOMAINS: [Domain; 4] = [
    Domain::Directory,
    Domain::Preferences,
    Domain::Profile,
    Domain::Sessions,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Domain {
    Directory,
    Preferences,
    Profile,
    Sessions,
}

fn domain(req: &syntra_core::proto::RpcRequest) -> Option<Domain> {
    use rpc::{accountservice as a, contactsservice as c, usersservice as u};
    Some(match req.method.as_str() {
        c::GET_CONTACTS | c::GET_SAVED | c::GET_BLOCKED | u::GET_USERS => Domain::Directory,
        u::GET_USER_COMPLETE => {
            if p::GetUserCompleteRequest::decode(req.payload.as_slice())
                .unwrap()
                .user_id
                == OWNER
            {
                Domain::Profile
            } else {
                Domain::Directory
            }
        }
        a::GET_PRIVACY
        | a::GET_NOTIFICATION_SETTINGS
        | a::GET_CONTENT_SETTINGS
        | a::GET_PROFILE_PHOTOS => Domain::Preferences,
        a::GET_SESSIONS => Domain::Sessions,
        _ => return None,
    })
}

#[derive(Default)]
struct Plan {
    hold: Vec<Domain>,
    on_cut: bool,
    split_discovery: bool,
    pages: VecDeque<Page>,
    after: Option<Vec<u8>>,
    reads: Vec<String>,
    cuts: usize,
    polls: Vec<Vec<u8>>,
}

impl Plan {
    // Sending a reply does not commit it. A rejected page must still be
    // available at the same position even if another change is now queued.
    fn poll(&mut self, after: &[u8]) -> Page {
        let current = self.after.get_or_insert_with(|| after.to_vec());
        if current.as_slice() != after {
            let next = match self.pages.pop_front() {
                Some(Page::Complete(batch) | Page::Partial(batch)) => batch.next_state.unwrap(),
                Some(Page::CaughtUp(state)) => state,
                Some(Page::ResetRequired(reset)) => reset.baseline.unwrap(),
                _ => panic!("unexpected recipient position change"),
            };
            assert!(next.checkpoint.as_ref() == after, "skipped recipient page");
            *current = after.to_vec();
        }
        self.pages
            .front()
            .cloned()
            .unwrap_or_else(|| Page::CaughtUp(state(after)))
    }
}

struct Held(Domain, oneshot::Sender<Option<Vec<u8>>>);

struct Gateway {
    plan: Arc<Mutex<Plan>>,
    intercept: Intercept,
    held: mpsc::UnboundedReceiver<Held>,
    task: tokio::task::JoinHandle<()>,
}

fn state(checkpoint: &[u8]) -> p::UpdateState {
    p::UpdateState {
        checkpoint: checkpoint.to_vec().into(),
    }
}

fn complete(changes: Vec<Change>, checkpoint: &[u8]) -> Page {
    Page::Complete(p::UpdateBatch {
        updates: changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect(),
        next_state: Some(state(checkpoint)),
    })
}

impl Gateway {
    fn new() -> Self {
        let plan = Arc::new(Mutex::new(Plan::default()));
        let shared = plan.clone();
        let (intercept, mut calls) = mpsc::unbounded_channel::<(
            syntra_core::proto::RpcRequest,
            oneshot::Sender<Option<Vec<u8>>>,
        )>();
        let (held, receive) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some((req, reply)) = calls.recv().await {
                let mut plan = shared.lock().unwrap();
                plan.reads.push(req.method.clone());
                let bytes = match req.method.as_str() {
                    rpc::messagesservice::GET_DIALOGS if plan.split_discovery => {
                        let query = p::GetDialogsRequest::decode(req.payload.as_slice()).unwrap();
                        let next_cursor = match query.cursor.as_deref() {
                            None => Some("tail".into()),
                            Some("tail") => None,
                            _ => panic!("unexpected dialog continuation"),
                        };
                        Some(
                            p::GetDialogsResponse {
                                next_cursor,
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        )
                    }
                    rpc::paymentsservice::GET_MY_ENTITLEMENTS
                    | rpc::boostsservice::GET_MY_BOOSTS => Some(
                        crate::client::cloud::empty_inventory_reply(&req.method, &req.payload)
                            .unwrap(),
                    ),
                    rpc::updatesservice::GET_UPDATE_STATE => {
                        assert!(p::GetUpdateStateRequest::decode(req.payload.as_slice()).is_ok());
                        plan.cuts += 1;
                        assert!(plan.after.replace(b"cut".to_vec()).is_none());
                        if plan.on_cut {
                            plan.hold = DOMAINS.to_vec();
                        }
                        Some(
                            p::GetUpdateStateResponse {
                                state: Some(state(b"cut")),
                            }
                            .encode_to_vec(),
                        )
                    }
                    rpc::updatesservice::LIST_UPDATES => {
                        let req = p::ListUpdatesRequest::decode(req.payload.as_slice()).unwrap();
                        assert_eq!(req.limit, 32);
                        plan.polls.push(req.after_checkpoint.to_vec());
                        let result = plan.poll(&req.after_checkpoint);
                        Some(
                            p::ListUpdatesResponse {
                                result: Some(result),
                            }
                            .encode_to_vec(),
                        )
                    }
                    _ => {
                        if let Some(d) = domain(&req).filter(|d| plan.hold.contains(d)) {
                            held.send(Held(d, reply)).unwrap();
                            continue;
                        }
                        None
                    }
                };
                let _ = reply.send(bytes);
            }
        });
        Self {
            plan,
            intercept,
            held: receive,
            task,
        }
    }

    async fn restore(&self, path: &str, store: Arc<Active>) -> (Client, HostHandle) {
        let (client, host, _) =
            restore_intercepted(path, store, false, Some(self.intercept.clone())).await;
        (client, host)
    }

    async fn held(&mut self, expected: &[Domain]) -> Vec<Held> {
        timeout(DEADLINE, async {
            let mut pending = expected.to_vec();
            let mut replies = Vec::new();
            while !pending.is_empty() {
                // A rejected page can need the supervisor's five-second
                // retry. Once a read is held, stay inside its RPC budget.
                let budget = if replies.is_empty() {
                    DEADLINE
                } else {
                    Duration::from_secs(4)
                };
                let held = timeout(budget, self.held.recv())
                    .await
                    .unwrap_or_else(|_| {
                        panic!(
                            "missing actual read owners: {pending:?}; reads: {:?}",
                            self.plan.lock().unwrap().reads
                        )
                    })
                    .unwrap();
                assert!(!held.1.is_closed());
                if let Some(index) = pending.iter().position(|d| *d == held.0) {
                    pending.remove(index);
                }
                replies.push(held);
            }
            replies
        })
        .await
        .expect("actual read owner did not reissue repair")
    }

    fn release(&mut self, mut replies: Vec<Held>) {
        self.plan.lock().unwrap().hold.clear();
        while let Ok(reply) = self.held.try_recv() {
            replies.push(reply);
        }
        for Held(_, reply) in replies {
            let _ = reply.send(None); // The shared gateway supplies its real typed response.
        }
    }

    async fn page(&self, client: &Client, page: Page, hold: &[Domain]) {
        {
            let mut plan = self.plan.lock().unwrap();
            plan.hold = hold.to_vec();
            plan.pages.push_back(page);
        }
        client.live_mgr().await.unwrap().handle_hint(&[]).await;
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn until(mut ready: impl AsyncFnMut() -> bool) {
    timeout(DEADLINE, async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker/supervisor did not reach expected state");
}

fn progress(db: &rusqlite::Connection) -> (Vec<u8>, i64, i64) {
    db.query_row(
        "SELECT checkpoint,pending,(SELECT count(*) FROM recipient_account_work_v1)
        FROM recipient_updates_v1 WHERE principal='user:42'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn obligations(db: &rusqlite::Connection) -> Vec<(i64, i64, i64)> {
    db.prepare(
        "SELECT kind,selector,revision FROM recipient_account_work_v1
        WHERE principal='user:42' ORDER BY kind,selector",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

// CaughtUp does not exclude contention on the final delivery check. Only
// repeat a refused local read while the same session and snapshots remain.
async fn local_read<T>(
    client: &Client,
    db: &rusqlite::Connection,
    refusal: &str,
    read: impl AsyncFn() -> Result<T, crate::TinkleError>,
) -> T {
    let account = committed(db);
    let recipient = progress(db);
    let generation = client.session_generation().unwrap();
    timeout(WAIT, async {
        loop {
            match read().await {
                Err(crate::TinkleError::Sync(reason)) if reason == refusal => {
                    assert!(client.session_state.active_on(&generation));
                    assert_eq!(client.cloud_sync_status().await, CloudSyncStatus::CaughtUp);
                    assert_eq!(committed(db), account);
                    assert_eq!(progress(db), recipient);
                    tokio::task::yield_now().await;
                }
                result => return result.unwrap(),
            }
        }
    })
    .await
    .expect("local delivery did not stabilize")
}

async fn caught_up(client: &Client, db: &rusqlite::Connection, checkpoint: &[u8]) {
    let wait = timeout(DEADLINE, async {
        while client.cloud_sync_status().await != CloudSyncStatus::CaughtUp {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        wait.is_ok(),
        "status {:?}, recipient {:?}, account {:?}",
        client.cloud_sync_status().await,
        progress(db),
        committed(db)
    );
    assert_eq!(progress(db), (checkpoint.to_vec(), 0, 0));
    assert!(matches!(committed(db), Some((_, _, true, 5, 12))));
    assert_eq!(
        client
            .account()
            .local_self_profile()
            .await
            .unwrap()
            .unwrap()
            .display_name,
        "Owner"
    );
    let peer = local_read(client, db, "directory scope changed", async || {
        client.local_user_profile(OWNER, PEER).await
    })
    .await;
    assert!(matches!(peer,
        LocalUser::Visible { profile } if profile.name.as_deref() == Some("Ari")));
    let sessions = local_read(client, db, "account preference scope changed", async || {
        client.account().local_session_summaries(OWNER).await
    })
    .await
    .unwrap();
    assert!(sessions.fresh && sessions.value.len() == 1 && sessions.value[0].active_date > 0);
}

async fn blocked(client: &Client, db: &rusqlite::Connection, checkpoint: &[u8], pending: i64) {
    until(async || {
        let (token, work, count) = progress(db);
        token == checkpoint
            && work == pending
            && count > 0
            && client.cloud_sync_status().await == CloudSyncStatus::Failed
    })
    .await;
    // A new pass consumes the request before it can publish Failed again.
    // Keep the replies held through that pass, not just a timer interval.
    let durable = progress(db);
    let work = obligations(db);
    let mut status = client.live_mgr().await.unwrap().cloud_status.subscribe();
    client.request_sync(OWNER).await.unwrap();
    timeout(
        DEADLINE,
        status.wait_for(|state| {
            assert_ne!(state.status, CloudSyncStatus::CaughtUp);
            !state.requested && state.status == CloudSyncStatus::Failed
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_ne!(client.cloud_sync_status().await, CloudSyncStatus::CaughtUp);
    assert_eq!(progress(db), durable);
    assert_eq!(obligations(db), work);
}

async fn initialized(
    path: &str,
    store: Arc<Active>,
    gate: &Gateway,
) -> (Client, HostHandle, rusqlite::Connection) {
    let (client, host) = gate.restore(path, store).await;
    let db = rusqlite::Connection::open(path).unwrap();
    populate(&client, &db).await;
    assert!(!client.committed_sync_enabled());
    (client, host, db)
}

fn hints() -> Vec<Change> {
    vec![
        Change::UserChanged(p::UserChanged { user_id: PEER }),
        Change::ContactsChanged(Default::default()),
        Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: PEER,
            blocked: true,
        }),
        Change::PrivacyChanged(p::PrivacyChanged { kind: 4 }),
        Change::NotificationSettingsChanged(p::NotificationSettingsChanged { scopes: vec![2] }),
        Change::ContentSettingsChanged(Default::default()),
        Change::ProfilePhotosChanged(p::ProfilePhotosChanged { user_id: OWNER }),
        Change::SessionChanged(p::SessionChanged {
            session_id: "22222222-2222-4222-8222-222222222222".into(),
        }),
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn recipient_initial_cut_and_reset_wait_for_all_actual_account_workers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let mut gate = Gateway::new();
    let (client, host, db) = initialized(path, Active::fixture(), &gate).await;
    gate.plan.lock().unwrap().on_cut = true;
    client.start_committed_sync().await.unwrap();
    let held = gate.held(&DOMAINS).await;
    blocked(&client, &db, b"cut", 1).await;
    assert!(matches!(committed(&db), Some((_, _, false, 0, 0))));
    gate.release(held);
    caught_up(&client, &db, b"cut").await;
    gate.page(
        &client,
        Page::ResetRequired(p::UpdateResetRequired {
            baseline: Some(state(b"reset")),
        }),
        &DOMAINS,
    )
    .await;
    let held = gate.held(&DOMAINS).await;
    blocked(&client, &db, b"reset", 1).await;
    assert!(matches!(committed(&db), Some((_, _, false, 0, 0))));
    gate.release(held);
    caught_up(&client, &db, b"reset").await;
    assert_eq!(gate.plan.lock().unwrap().cuts, 1);
    client.stop().await;
    host.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn recipient_all_eight_tags_wait_for_real_replies_and_refence_inflight_hints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let mut gate = Gateway::new();
    let (client, host, db) = initialized(path, Active::fixture(), &gate).await;
    client.start_committed_sync().await.unwrap();
    caught_up(&client, &db, b"cut").await;
    for (index, change) in hints()
        .into_iter()
        .chain([Change::UserChanged(p::UserChanged { user_id: OWNER })])
        .enumerate()
    {
        let domain = match index {
            0..=2 => Domain::Directory,
            3..=6 => Domain::Preferences,
            7 => Domain::Sessions,
            _ => Domain::Profile,
        };
        let checkpoint = if index < 8 {
            format!("tag-{}", 28 + index)
        } else {
            "tag-28-owner".into()
        };
        gate.page(
            &client,
            complete(vec![change.clone()], checkpoint.as_bytes()),
            &[domain],
        )
        .await;
        let held = gate.held(&[domain]).await;
        blocked(&client, &db, checkpoint.as_bytes(), 2).await;
        if matches!(index, 5 | 8) {
            // A new hint while held must fence the preference snapshot / profile counter.
            client
                .session_generation()
                .unwrap()
                .profile_hint(&[p::Update {
                    change: Some(change),
                }]);
            let replacement = gate.held(&[domain]).await;
            for Held(_, reply) in held {
                let _ = reply.send(None);
            }
            blocked(&client, &db, checkpoint.as_bytes(), 2).await;
            let payloads: i64 = db.query_row(if index == 5 {
                "SELECT count(payload) FROM account_preferences_v1 WHERE principal='user:42' AND slot=10"
            } else {
                "SELECT count(phone) FROM self_profile_v1 WHERE principal='user:42'"
            },
                [], |r| r.get(0),
            ).unwrap();
            assert_eq!(
                payloads, 0,
                "the reply captured before the hint must stay fenced"
            );
            gate.release(replacement);
        } else {
            gate.release(held);
        }
        caught_up(&client, &db, checkpoint.as_bytes()).await;
        if index == 2 {
            let blocked = local_read(&client, &db, "directory scope changed", async || {
                client.local_is_blocked(OWNER, PEER).await
            })
            .await;
            assert_eq!(
                blocked,
                Some(false),
                "the recipient block bit is not an authoritative read"
            );
        }
    }
    {
        let plan = gate.plan.lock().unwrap();
        for method in [
            rpc::contactsservice::GET_CONTACTS,
            rpc::contactsservice::GET_SAVED,
            rpc::contactsservice::GET_BLOCKED,
            rpc::usersservice::GET_USERS,
            rpc::usersservice::GET_USER_COMPLETE,
            rpc::accountservice::GET_PRIVACY,
            rpc::accountservice::GET_NOTIFICATION_SETTINGS,
            rpc::accountservice::GET_CONTENT_SETTINGS,
            rpc::accountservice::GET_PROFILE_PHOTOS,
            rpc::accountservice::GET_SESSIONS,
        ] {
            assert!(
                plan.reads.iter().filter(|m| m.as_str() == method).count() >= 2,
                "{method}"
            );
        }
    }
    client.stop().await;
    host.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn recipient_interrupted_restart_reissues_durable_work_without_reseeding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let mut gate = Gateway::new();
    let (client, host, db) = initialized(path, store.clone(), &gate).await;
    client.start_committed_sync().await.unwrap();
    caught_up(&client, &db, b"cut").await;
    let mut changes = hints();
    changes.push(Change::UserChanged(p::UserChanged { user_id: OWNER }));
    gate.page(&client, complete(changes, b"durable"), &DOMAINS)
        .await;
    let held = gate.held(&DOMAINS).await;
    blocked(&client, &db, b"durable", 2).await;
    client.stop().await;
    host.close().await;
    drop(client);
    gate.release(held);
    let durable = progress(&db);
    let work = obligations(&db);
    assert_eq!(durable.0, b"durable");
    assert!(durable.2 > 0);
    drop(gate);

    let mut gate = Gateway::new();
    let (client, host) = gate.restore(path, store).await;
    // Startup review can own InitConnect. Hold the reissued repair, not that first RPC.
    let startup = client.subscribe_session_state().await.unwrap();
    crate::session_review_tests::review(&startup).await;
    startup.stop();
    assert!(!client.committed_sync_enabled());
    assert_eq!(obligations(&db), work);
    gate.plan.lock().unwrap().hold = DOMAINS.to_vec();
    client.start_committed_sync().await.unwrap();
    let held = gate.held(&DOMAINS).await;
    assert!(held.iter().all(|Held(_, reply)| !reply.is_closed()));
    blocked(&client, &db, b"durable", 2).await;
    assert_eq!(progress(&db), durable);
    assert_eq!(obligations(&db), work);
    assert_eq!(
        gate.plan.lock().unwrap().cuts,
        0,
        "restart must not replace the cut"
    );
    gate.release(held);
    caught_up(&client, &db, b"durable").await;
    assert!(gate
        .plan
        .lock()
        .unwrap()
        .polls
        .iter()
        .all(|p| p == b"durable"));
    client.stop().await;
    host.close().await;
}
