//! The durable queues, not the order in which their workers run, own completion.
use super::*;
use tinkle_sdk_schema::methods::{channelsservice::GET_CHANNEL_MESSAGES, messagesservice as m};

const USER: &str = "user:42";
const ROOM: &str = "target:room:7";

impl Fixture {
    async fn held_read(&mut self, method: &str) -> Reply {
        let (r, reply) = timeout(WAIT, self.held.recv()).await.unwrap().unwrap();
        assert_eq!(r.method, method);
        match method {
            m::GET_UNREAD_MENTIONS => {
                let req = p::GetUnreadMentionsRequest::decode(&*r.payload).unwrap();
                assert_eq!(req.target, Some(parse_target_key("target:user:7").unwrap()));
                assert_eq!((req.offset_id, req.limit), (0, 32));
            }
            GET_CHANNEL_MESSAGES => {
                let req = p::GetChannelMessagesRequest::decode(&*r.payload).unwrap();
                assert_eq!(req.channel_id, 7);
                assert_eq!(req.message_ids, [8]);
            }
            GET_RECENT_REACTIONS => assert!(r.payload.is_empty()),
            LIST_UPDATES => {
                let req = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                assert_eq!(&*req.after_checkpoint, b"cut");
            }
            _ => panic!("unexpected repair"),
        }
        assert!(!reply.0.is_closed());
        reply
    }

    async fn blocked(&self, checkpoint: &[u8], pending: i64) {
        timeout(WAIT, async {
            loop {
                let status = self.client.cloud_sync_status().await;
                assert_ne!(status, Status::CaughtUp);
                if status == Status::Failed {
                    assert_eq!(self.progress(), (checkpoint.to_vec(), pending, false));
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn non_broad_refresh_waits_for_unread_and_exact_channel_across_reopen() {
    for method in [m::GET_UNREAD_MENTIONS, GET_CHANNEL_MESSAGES] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let path = path.to_str().unwrap();
        let mut f = Fixture::start(path, false).await;
        let change = if method == GET_CHANNEL_MESSAGES {
            let chat = p::Chat {
                chat_id: 7,
                chat_type: p::ChatType::Channel as i32,
                ..Default::default()
            };
            f.client
                .sqlite_storage()
                .unwrap()
                .upsert_chat(
                    USER,
                    &tinkle_sdk_storage::ChatRow {
                        chat_id: 7,
                        proto: chat.encode_to_vec(),
                    },
                )
                .unwrap();
            Change::MessageChanged(p::MessageChanged {
                target: Some(parse_target_key(ROOM).unwrap()),
                message_id: 8,
                body_revision: 3,
                change_kind: p::TargetChangeKind::Deleted as i32,
                ..Default::default()
            })
        } else {
            Change::UnreadMentionsChanged(p::UnreadMentionsChanged {
                target: Some(parse_target_key("target:user:7").unwrap()),
                thread_root_id: None,
            })
        };
        f.send(batch(vec![change]), false, false).await;
        let old = f.held_read(method).await;
        f.blocked(b"next", 2).await;
        f.stop().await;
        drop(old);

        let mut f = Fixture::open(path, false, false).await;
        let held = f.held_read(method).await;
        f.blocked(b"next", 2).await;
        assert_eq!(f.plan.lock().unwrap().cuts, 0);
        // Concurrent discovery can retire the unread worker's first dialog
        // fence. Let the real worker retry the exact read under its new proof.
        f.plan.lock().unwrap().release_lists = true;
        held.send(vec![]).unwrap();
        f.wait(b"next", 0, Status::CaughtUp).await;
        let query =
            "SELECT (SELECT count(*) FROM unread_work) + (SELECT count(*) FROM channel_reads_v1)";
        let left: i64 = f.sql.query_row(query, [], |r| r.get(0)).unwrap();
        assert_eq!(left, 0);
        f.stop().await;
    }
}

fn terminal() -> Vec<u8> {
    p::ListUpdatesResponse {
        result: Some(ResultPage::CaughtUp(state(b"filtered"))),
    }
    .encode_to_vec()
}

impl Fixture {
    async fn terminal_poll(&mut self) {
        self.client.request_sync(42).await.unwrap();
        self.held_read(LIST_UPDATES).await.send(terminal()).unwrap();
    }

    async fn finish_terminal(&self, reply: Reply) {
        // A provisional poll can commit the token while local discovery is
        // still busy. Only the held reply may advance it. A subsequent
        // confirmation must start at that exact token and merely echo it.
        let count = {
            let mut plan = self.plan.lock().unwrap();
            assert!(plan.hold_poll && plan.page.is_none());
            assert_eq!(plan.polls.last().unwrap(), b"cut");
            plan.hold_poll = false;
            plan.polls.len()
        };
        reply.send(terminal()).unwrap();
        self.wait(b"filtered", 0, Status::CaughtUp).await;
        let plan = self.plan.lock().unwrap();
        assert!(plan.polls[count..].iter().all(|after| after == b"filtered"));
    }

    fn present(&self, query: &str) -> bool {
        self.sql.query_row(query, [], |r| r.get(0)).unwrap()
    }

    async fn after_replacement(&mut self, query: &str) {
        let g = self.client.session_generation().unwrap();
        timeout(PAGE_TIME, async {
            while !g.account_updates.current(g.account_updates.revision()) || !self.present(query) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        self.client.request_sync(42).await.unwrap();
        let current = self.held_read(LIST_UPDATES).await;
        self.finish_terminal(current).await;
        assert_eq!(self.plan.lock().unwrap().cuts, 1);
    }
}

#[tokio::test]
async fn terminal_waits_for_sidecar_withdrawal_and_repair_even_on_drop() {
    use tinkle_sdk_schema::methods::usersservice::GET_USERS;

    for cancel in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
        let g = f.client.session_generation().unwrap();
        let mut ingress = crate::directory::UserIngress::capture(&f.client)
            .await
            .unwrap()
            .unwrap();
        let mut sweeps = g.account_updates.directory_sweep.subscribe();
        let checked = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut sidecar = Box::pin(crate::client::self_profile::ACCOUNT_SCOPE_HOLD.scope(
            (checked.clone(), resume.clone()),
            ingress.drain_sidecar_peers(),
        ));
        f.plan.lock().unwrap().hold_poll = true;
        f.plan.lock().unwrap().hold_account = Some(GET_USERS);
        // Poll the actual sidecar drain before yielding to the directory worker.
        g.profile_hint(&[p::Update {
            change: Some(Change::UserChanged(p::UserChanged { user_id: 7 })),
        }]);
        assert!(futures_util::poll!(&mut sidecar).is_pending());
        assert!(g.account_updates.queues_empty());
        let revision = g.account_updates.revision()[0];
        timeout(PAGE_TIME, async {
            tokio::select! {
                _ = checked.notified() => (),
                _ = &mut sidecar => panic!("sidecar did not hold a withdrawal"),
            }
            sweeps.wait_for(|&n| n == revision).await.unwrap();
        })
        .await
        .unwrap();
        f.terminal_poll().await;
        f.blocked(b"cut", 0).await;
        if cancel {
            drop(sidecar);
        } else {
            resume.notify_one();
            timeout(PAGE_TIME, sidecar).await.unwrap().unwrap();
        }
        drop(ingress);
        let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, GET_USERS);
        let req = p::GetUsersRequest::decode(&*req.payload).unwrap();
        assert_eq!(req.users.len(), 1);
        assert_eq!(req.users[0].user_id, 7);
        let query = "SELECT basic IS NOT NULL AND extended IS NOT NULL FROM directory_v1
                     WHERE principal='user:42' AND user_id=7";
        assert!(!f.present(query));
        f.terminal_poll().await;
        f.blocked(b"cut", 0).await;
        f.plan.lock().unwrap().hold_account = None;
        let replacement = p::GetUsersResponse {
            users: vec![p::User {
                user_type: Some(p::user::UserType::Empty(p::user::Empty { id: 7 })),
            }],
        };
        reply.send(replacement.encode_to_vec()).unwrap();
        f.after_replacement(query).await;
        f.stop().await;
    }
}

#[tokio::test]
async fn terminal_waits_for_retained_command_preference_reread() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    let query = "SELECT payload IS NOT NULL FROM account_preferences_v1
                 WHERE principal='user:42' AND slot=10";
    assert!(f.present(query));
    let before = g.account_updates.revision();
    f.plan.lock().unwrap().hold_poll = true;
    f.plan.lock().unwrap().hold_account = Some(a::RESET_NOTIFICATION_SETTINGS);
    let account = f.client.account();
    let (result, ()) = tokio::join!(account.reset_notification_preferences(42), async {
        let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, a::RESET_NOTIFICATION_SETTINGS);
        f.plan.lock().unwrap().hold_account = Some(a::GET_CONTENT_SETTINGS);
        let receipt = p::ResetNotificationSettingsResponse {
            settings: (1..=3)
                .map(|scope| p::NotificationSetting {
                    scope,
                    enabled: Some(true),
                    preview: Some(true),
                    ..Default::default()
                })
                .collect(),
            updates: vec![p::Update {
                change: Some(Change::ContentSettingsChanged(Default::default())),
            }],
        };
        reply.send(receipt.encode_to_vec()).unwrap();
    });
    result.unwrap();
    let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_CONTENT_SETTINGS);
    assert!(g.profile.get().unwrap().withdrawals.settled());
    assert!(!f.present(query));
    f.terminal_poll().await;
    f.blocked(b"cut", 0).await;
    assert_eq!(g.account_updates.revision(), [before[0], before[1] + 1]);
    f.plan.lock().unwrap().hold_account = None;
    reply.send(Plan::default().answer(&req).unwrap()).unwrap();
    f.after_replacement(query).await;
    f.stop().await;
}

#[tokio::test]
async fn predecessor_withdrawal_fences_successor_terminal_poll() {
    delayed_withdrawal(10, None).await;
}

#[tokio::test]
async fn predecessor_requeue_fences_successor_terminal_poll() {
    delayed_withdrawal(10, Some(Change::ContentSettingsChanged(Default::default()))).await;
}

#[tokio::test]
async fn recipient_reset_withdraws_unread_sessions_until_a_fresh_review() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let mut f = Fixture::authorized(
        path.to_str().unwrap(),
        false,
        false,
        4102444800,
        Some((true, None)),
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let observer = f.client.subscribe_session_state().await.unwrap();
    let before = crate::session_review_tests::review(&observer).await;
    assert_eq!(before.sessions.unwrap()[0].id, SESSION);
    observer.stop();
    let unread = f.client.subscribe_session_state().await.unwrap();
    f.send(
        ResultPage::ResetRequired(p::UpdateResetRequired {
            baseline: Some(state(b"reset")),
        }),
        false,
        true,
    )
    .await;
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_SESSIONS);
    assert!(!held.0.is_closed());
    assert_eq!(f.progress(), (b"reset".to_vec(), 1, true));
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    let withdrawn = unread.next().await.unwrap();
    assert!(withdrawn.sessions.is_none());
    assert!(withdrawn.revision > before.revision);
    unread.stop();
    let fresh = f.client.subscribe_session_state().await.unwrap();
    assert!(fresh.next().await.unwrap().sessions.is_none());
    f.plan.lock().unwrap().sessions = false;
    held.send(sessions()).unwrap();
    let reviewed = crate::session_review_tests::review(&fresh).await;
    assert_eq!(reviewed.sessions.unwrap()[0].id, SESSION);
    f.wait(b"reset", 0, Status::CaughtUp).await;
    f.stop().await;
}

#[tokio::test]
async fn live_slot_12_keeps_one_review() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    let caller = f.client.for_session_generation(g.clone());
    let (epoch, review) = caller.session_state.preference_epoch(&g).unwrap();
    let query = "SELECT payload IS NOT NULL FROM account_preferences_v1
                 WHERE principal='user:42' AND slot=12";
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_poll = true;
        plan.sessions = true;
        plan.reads.clear();
    }
    let hint = p::Update {
        change: Some(Change::SessionChanged(p::SessionChanged {
            session_id: SESSION.into(),
        })),
    };
    crate::preferences::reply_account_hints(&caller, 42, &[hint])
        .await
        .unwrap();
    let (req, reply) = timeout(PAGE_TIME, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_SESSIONS);
    assert!(!f.present(query));
    f.terminal_poll().await;
    f.blocked(b"cut", 0).await;
    f.plan.lock().unwrap().sessions = false;
    reply.send(sessions()).unwrap();
    f.after_replacement(query).await;
    assert_eq!(
        caller.session_state.preference_epoch(&g),
        Some((epoch, review + 1))
    );
    {
        let plan = f.plan.lock().unwrap();
        let count = plan.reads.iter().filter(|m| *m == a::GET_SESSIONS).count();
        assert_eq!(count, 1);
    }
    f.stop().await;
}

#[tokio::test]
async fn retained_slot_12_wakes_one_successor_review() {
    delayed_withdrawal(12, None).await;
}

#[tokio::test]
async fn requeued_session_wakes_one_successor_review() {
    let change = Change::SessionChanged(p::SessionChanged {
        session_id: SESSION.into(),
    });
    delayed_withdrawal(12, Some(change)).await;
}

#[tokio::test]
async fn full_withdrawal_wakes_one_successor_review() {
    delayed_withdrawal(12, Some(Change::ReconciliationRequired(Default::default()))).await;
}

async fn delayed_withdrawal(slot: u8, requeue: Option<Change>) {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let old = f.client.session_generation().unwrap();
    let producer = f.client.account_producer().unwrap().unwrap();
    let (tx, held) = mpsc::channel(12);
    let (connected, host) = timeout(WAIT, async {
        tokio::join!(
            f.client.reconnect(),
            Fixture::accept(&f.listener, f.plan.clone(), tx)
        )
    })
    .await
    .unwrap();
    connected.unwrap();
    f.host.close().await;
    f.host = host;
    f.held = held;
    let next = f.client.session_generation().unwrap();
    assert!(!Arc::ptr_eq(&old, &next));
    let profile = next.profile.get().unwrap();
    assert!(Arc::ptr_eq(old.profile.get().unwrap(), profile));
    assert_eq!(
        old.account_incarnation.get(),
        next.account_incarnation.get()
    );
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let query = format!(
        "SELECT payload IS NOT NULL FROM account_preferences_v1
         WHERE principal='user:42' AND slot={slot}"
    );
    timeout(PAGE_TIME, async {
        while !f.present(&query) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let stale = f.held_read(LIST_UPDATES).await;
    let before = next.account_updates.revision();
    let (epoch, review) = f.client.session_state.preference_epoch(&next).unwrap();
    let method = if slot == 12 {
        a::GET_SESSIONS
    } else {
        a::GET_CONTENT_SETTINGS
    };
    let full = matches!(requeue, Some(Change::ReconciliationRequired(_)));
    {
        let mut plan = f.plan.lock().unwrap();
        plan.reads.clear();
        plan.hold_account = Some(method);
    }
    // A retained producer can submit negatives, never a positive, after teardown.
    if requeue.is_some() {
        // A cancelled batch returns through the disconnected socket's queue.
        old.account_updates.hints(&[p::Update { change: requeue }]);
    } else {
        crate::account_sync::retain_account(&old, &[], &[slot], &tokio::runtime::Handle::current());
    }
    drop(producer);
    timeout(PAGE_TIME, profile.withdrawals.ready())
        .await
        .unwrap()
        .unwrap();
    assert!(profile.withdrawals.settled());
    assert!(!f.present(&query));
    stale.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    assert_eq!(
        next.account_updates.revision(),
        [before[0] + u64::from(full), before[1] + 1]
    );
    let (req, reply) = timeout(PAGE_TIME, f.held.recv())
        .await
        .unwrap_or_else(|_| panic!("missing successor {method}"))
        .unwrap();
    assert_eq!(req.method, method);
    assert!(req.payload.is_empty());
    f.terminal_poll().await;
    f.blocked(b"cut", 0).await;
    assert!(!f.present(&query));
    f.plan.lock().unwrap().hold_account = None;
    reply.send(Plan::default().answer(&req).unwrap()).unwrap();
    f.after_replacement(&query).await;
    let reviews = u64::from(slot == 12);
    assert_eq!(
        f.client.session_state.preference_epoch(&next),
        Some((epoch, review + reviews))
    );
    {
        let plan = f.plan.lock().unwrap();
        let count = plan.reads.iter().filter(|m| *m == a::GET_SESSIONS).count();
        assert_eq!(count, usize::from(slot == 12));
    }
    f.stop().await;
}

#[tokio::test]
async fn positive_dialog_count_requires_discovery_before_terminal_poll() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    f.plan.lock().unwrap().unread_head = true;
    let hint = Change::DialogChanged(p::DialogChanged {
        target: Some(parse_target_key("target:user:7").unwrap()),
    });
    f.send(batch(vec![hint]), false, false).await;
    let held = f.held_read(m::GET_UNREAD_MENTIONS).await;
    f.blocked(b"next", 2).await;
    f.plan.lock().unwrap().release_lists = true;
    held.send(vec![]).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    f.stop().await;
}

#[tokio::test]
async fn pending_action_blocks_non_broad_refresh_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let f = Fixture::start(path, false).await;
    f.sql
        .execute(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
             VALUES('user:42',?,'pending','target:user:7','pending',X'01',14)",
            [&f.client.cloud_namespace],
        )
        .unwrap();
    let hint = Change::DialogChanged(p::DialogChanged {
        target: Some(parse_target_key("target:user:7").unwrap()),
    });
    f.send(batch(vec![hint]), false, false).await;
    f.blocked(b"next", 2).await;
    f.stop().await;
    let f = Fixture::open(path, false, false).await;
    f.blocked(b"next", 2).await;
    assert_eq!(f.plan.lock().unwrap().cuts, 0);
    let query = "SELECT state FROM outgoing_jobs WHERE job_id='pending'";
    let state: i64 = f.sql.query_row(query, [], |r| r.get(0)).unwrap();
    assert_eq!(state, 14);
    f.stop().await;
}

#[tokio::test]
async fn first_protected_cut_retires_ordinary_reactions_and_a_late_read_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let mut f = Fixture::with_plan(
        path,
        4102444800,
        None,
        Plan {
            ordinary: true,
            ..Default::default()
        },
    )
    .await;
    let choices = p::GetRecentReactionsResponse {
        reactions: vec![p::Reaction {
            emoticon: "⭐".into(),
            ..Default::default()
        }],
    }
    .encode_to_vec();
    f.held_read(GET_RECENT_REACTIONS)
        .await
        .send(choices.clone())
        .unwrap();
    timeout(WAIT, async {
        loop {
            if f.client.cloud_sync_status().await == Status::CaughtUp
                && f.client
                    .local_recent_reactions()
                    .await
                    .is_ok_and(|r| r.choices.is_some_and(|items| items.len() == 1))
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!f.present("SELECT EXISTS(SELECT 1 FROM recipient_updates_v1)"));
    let database = f
        .client
        .sqlite_storage()
        .unwrap()
        .authored_cache_identity()
        .unwrap();

    // Keep the same Returning socket. The old read must lose its projection
    // proof, not merely fail because its connection was closed.
    let reader = f.client.clone();
    let (late, discovery) = timeout(WAIT, async {
        tokio::join!(reader.load_recent_reactions(42), async {
            let held = f.held_read(GET_RECENT_REACTIONS).await;
            f.plan.lock().unwrap().hold_account = Some(m::GET_DIALOGS);
            f.client
                .start_cloud(Mode::protected_fixture(&f.client, true, None))
                .await
                .unwrap();
            let (req, discovery) = f.held.recv().await.unwrap();
            assert_eq!(req.method, m::GET_DIALOGS);
            assert_eq!(f.progress(), (b"cut".to_vec(), 1, true));
            assert!(f.plan.lock().unwrap().polls.is_empty());
            assert!(f
                .client
                .local_recent_reactions()
                .await
                .unwrap()
                .choices
                .is_none());
            held.send(choices).unwrap();
            discovery
        })
    })
    .await
    .unwrap();
    assert!(
        matches!(late, Err(TinkleError::Sync(reason)) if reason == "recent reactions scope changed")
    );
    assert!(!discovery.0.is_closed());
    drop(reader);
    f.stop().await;
    drop(discovery);

    let resumed = Fixture::authorized(
        path,
        false,
        false,
        4102444800,
        Some((false, Some(database))),
    )
    .await;
    resumed.wait(b"cut", 0, Status::CaughtUp).await;
    assert!(resumed
        .client
        .local_recent_reactions()
        .await
        .unwrap()
        .choices
        .is_none());
    {
        let plan = resumed.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(!plan.polls.is_empty());
        assert!(!plan.reads.iter().any(|m| m == GET_RECENT_REACTIONS));
    }
    resumed.stop().await;
}

#[tokio::test]
async fn filtered_terminal_waits_for_replaced_engagement_read_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let mut f = Fixture::start(path, false).await;
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let poll = f.held_read(LIST_UPDATES).await;
    let db = f.client.sqlite_storage().unwrap();
    let deployment = f.client.recipient_deployment().await.unwrap();
    let queue = || {
        db.capture_dialog_scope(USER)
            .unwrap()
            .queue_engagement(&db, &deployment, true, &[])
            .unwrap();
    };
    queue();
    let stale = f.held_read(GET_RECENT_REACTIONS).await;
    queue();
    stale.send(vec![]).unwrap();
    let held = f.held_read(GET_RECENT_REACTIONS).await;
    poll.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    assert!(db
        .local_recent_reactions(USER, &deployment)
        .unwrap()
        .is_none());
    f.stop().await;
    drop((held, db));

    let mut f = Fixture::open(path, false, false).await;
    let held = f.held_read(GET_RECENT_REACTIONS).await;
    f.blocked(b"cut", 0).await;
    assert_eq!(f.plan.lock().unwrap().cuts, 0);
    held.send(vec![]).unwrap();
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let db = f.client.sqlite_storage().unwrap();
    assert!(db
        .local_recent_reactions(USER, &deployment)
        .unwrap()
        .is_some());
    f.stop().await;
}

async fn held_account_commit(change: Option<Change>) {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    let (method, query) = match change {
        Some(Change::ContentSettingsChanged(_)) => (
            a::GET_CONTENT_SETTINGS,
            "SELECT count(payload) FROM account_preferences_v1 WHERE principal='user:42' AND slot=10",
        ),
        _ => (
            tinkle_sdk_schema::methods::usersservice::GET_USER_COMPLETE,
            "SELECT count(phone) FROM self_profile_v1 WHERE principal='user:42'",
        ),
    };
    let present = |f: &Fixture| f.sql.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap();
    assert_eq!(present(&f), 1);
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let poll = f.held_read(LIST_UPDATES).await;
    f.plan.lock().unwrap().hold_account = Some(method);
    let (entered, release) = f.client.pause_cache_write();
    poll.send(terminal()).unwrap();
    timeout(PAGE_TIME, entered).await.unwrap().unwrap();
    assert!(f.client.checkpoint_save.try_lock().is_err());
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    if change.is_some() {
        g.profile_hint(&[p::Update { change }]);
    } else {
        // Some command replies invalidate self without a directory hint.
        g.invalidate_profile();
    }
    release.send(()).unwrap();
    f.blocked(b"cut", 0).await;
    let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, method);
    assert_eq!(present(&f), 0);

    // Even a new poll must not count the withdrawal as a completed reread.
    f.client.request_sync(42).await.unwrap();
    let retry = f.held_read(LIST_UPDATES).await;
    retry.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    f.plan.lock().unwrap().hold_account = None;
    // Capture a poll before a second invalidation, but deliver it only after
    // the repair. Checking just for idle workers would credit this stale poll.
    f.client.request_sync(42).await.unwrap();
    let stale = f.held_read(LIST_UPDATES).await;
    reply.send(Plan::default().answer(&req).unwrap()).unwrap();
    let profile = g.profile.get().unwrap();
    let repaired = || {
        present(&f) == 1
            && profile.current(profile.revision())
            && g.account_updates.current(g.account_updates.revision())
    };
    timeout(PAGE_TIME, async {
        while !repaired() {
            sleep(Duration::from_millis(10)).await;
        }
        if method == a::GET_CONTENT_SETTINGS {
            g.profile_hint(&[p::Update {
                change: Some(Change::ContentSettingsChanged(Default::default())),
            }]);
        } else {
            g.invalidate_profile();
        }
        while !repaired() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stale.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    f.client.request_sync(42).await.unwrap();
    let current = f.held_read(LIST_UPDATES).await;
    f.finish_terminal(current).await;
    assert_eq!(f.plan.lock().unwrap().cuts, 1);
    f.stop().await;
}

#[tokio::test]
async fn owner_hint_during_terminal_commit() {
    held_account_commit(Some(Change::UserChanged(p::UserChanged { user_id: 42 }))).await;
}

#[tokio::test]
async fn independent_profile_hint_during_terminal_commit() {
    held_account_commit(None).await;
}

#[tokio::test]
async fn content_hint_during_terminal_commit() {
    held_account_commit(Some(Change::ContentSettingsChanged(Default::default()))).await;
}

#[tokio::test]
async fn content_hint_during_scan_commit_preserves_pending_work() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    let change = Change::ContentSettingsChanged(Default::default());
    f.plan.lock().unwrap().hold_account = Some(a::GET_CONTENT_SETTINGS);
    f.send(batch(vec![change.clone()]), false, false).await;
    let (req, first) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_CONTENT_SETTINGS);
    f.blocked(b"next", 2).await;
    let (entered, release) = f.client.pause_cache_write();
    first.send(Plan::default().answer(&req).unwrap()).unwrap();
    timeout(WAIT, entered).await.unwrap().unwrap();
    g.profile_hint(&[p::Update {
        change: Some(change),
    }]);
    release.send(()).unwrap();
    let (req, second) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_CONTENT_SETTINGS);
    f.blocked(b"next", 2).await;
    let query = "SELECT count(*) FROM recipient_account_work_v1 WHERE kind=4 AND selector=10";
    assert_eq!(
        f.sql.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
        1
    );
    f.plan.lock().unwrap().hold_account = None;
    second.send(Plan::default().answer(&req).unwrap()).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    f.stop().await;
}

#[tokio::test]
async fn newer_action_hint_fences_a_held_terminal_poll() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let poll = f.held_read(LIST_UPDATES).await;
    let manager = f.client.live_mgr().await.unwrap();
    let gate = f.client.checkpoint_save.clone().lock_owned().await;
    poll.send(terminal()).unwrap();
    timeout(PAGE_TIME, async {
        while f.client.pending_len().await != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    manager.mark_action_hint();
    drop(gate);
    f.blocked(b"cut", 0).await;
    let retry = f.held_read(LIST_UPDATES).await;
    f.finish_terminal(retry).await;
    f.stop().await;
}

#[tokio::test]
async fn live_account_hint_retires_both_status_views_before_the_next_terminal_poll() {
    use tinkle_sdk_schema::methods::usersservice::GET_USER_COMPLETE;
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("observations").to_str().unwrap(), false).await;
    for (method, kind, value) in [
        (
            c::GET_CONTACTS,
            "ContactsChanged",
            p::ContactsChanged {}.encode_to_vec(),
        ),
        (
            GET_USER_COMPLETE,
            "UserChanged",
            p::UserChanged { user_id: 42 }.encode_to_vec(),
        ),
        (
            a::GET_PRIVACY,
            "PrivacyChanged",
            p::PrivacyChanged { kind: 2 }.encode_to_vec(),
        ),
    ] {
        let observed = f.client.subscribe_sync_status(42).await.unwrap();
        assert_eq!(observed.next().await.unwrap(), Some(Status::CaughtUp));
        let polls = {
            let mut plan = f.plan.lock().unwrap();
            plan.hold_account = Some(method);
            plan.polls.len()
        };
        f.host
            .host
            .notify(
                prost_types::Any {
                    type_url: format!("type.googleapis.com/tinkle.v1.{kind}"),
                    value,
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
        let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(request.method, method);
        assert_eq!(f.client.cloud_sync_status().await, Status::CatchingUp);
        assert_eq!(
            timeout(PAGE_TIME, observed.next()).await.unwrap().unwrap(),
            Some(Status::CatchingUp)
        );
        assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
        {
            let mut plan = f.plan.lock().unwrap();
            assert_eq!(plan.polls.len(), polls);
            plan.hold_account = None;
            held.send(plan.answer(&request).unwrap()).unwrap();
        }
        f.wait(b"cut", 0, Status::CaughtUp).await;
        assert_eq!(
            timeout(PAGE_TIME, observed.next()).await.unwrap().unwrap(),
            Some(Status::CaughtUp)
        );
        observed.stop();
    }
    f.stop().await;
}

#[tokio::test]
async fn resumed_cut_waits_for_first_account_sweeps_without_live_hints() {
    use tinkle_sdk_schema::methods::usersservice::GET_USER_COMPLETE;
    for method in [c::GET_CONTACTS, a::GET_PRIVACY, GET_USER_COMPLETE] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("retained");
        let path = file.to_str().unwrap();
        let first =
            Fixture::authorized(path, false, false, 4_102_444_800, Some((true, None))).await;
        first.wait(b"cut", 0, Status::CaughtUp).await;
        first.stop().await;
        let mut f = Fixture::with_plan(
            path,
            4_102_444_800,
            Some((false, None)),
            Plan {
                hold_account: Some(method),
                hold_poll: true,
                ..Default::default()
            },
        )
        .await;
        let mut read = None;
        let mut poll = None;
        while read.is_none() || poll.is_none() {
            let (request, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
            if request.method == LIST_UPDATES {
                assert_eq!(
                    p::ListUpdatesRequest::decode(&*request.payload)
                        .unwrap()
                        .after_checkpoint
                        .as_ref(),
                    b"cut"
                );
                assert!(poll.replace(reply).is_none());
            } else {
                assert_eq!(request.method, method);
                assert!(read.replace((request, reply)).is_none());
            }
        }
        poll.unwrap().send(terminal()).unwrap();
        f.blocked(b"cut", 0).await;
        let (req, reply) = read.unwrap();
        {
            let mut plan = f.plan.lock().unwrap();
            assert_eq!(plan.cuts, 0);
            plan.hold_account = None;
            plan.hold_poll = false;
            reply.send(plan.answer(&req).unwrap()).unwrap();
        }
        f.client.request_sync(42).await.unwrap();
        f.wait(b"cut", 0, Status::CaughtUp).await;
        f.stop().await;
    }
}

#[tokio::test]
async fn non_broad_terminal_requires_current_session_and_help_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let poll = f.held_read(LIST_UPDATES).await;
    f.plan.lock().unwrap().sessions = true;
    f.client.session_state.dirty(Some(g.clone()));
    let (req, review) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, a::GET_SESSIONS);
    poll.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    // A subsequent poll captures the new demand, but the prior persisted
    // session stamp must not satisfy it while the replacement is held.
    f.client.request_sync(42).await.unwrap();
    let retry = f.held_read(LIST_UPDATES).await;
    retry.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    f.plan.lock().unwrap().sessions = false;
    review.send(sessions()).unwrap();
    f.client.request_sync(42).await.unwrap();
    let poll = f.held_read(LIST_UPDATES).await;
    f.plan.lock().unwrap().hold = true;
    g.cloud.hint();
    let (s, a, _) = f.pair().await;
    poll.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    f.client.request_sync(42).await.unwrap();
    let retry = f.held_read(LIST_UPDATES).await;
    s.send(service(311)).unwrap();
    a.send(app()).unwrap();
    timeout(PAGE_TIME, async {
        while f.row().1 != service(311) || g.cloud.confirmation().is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    retry.send(terminal()).unwrap();
    f.blocked(b"cut", 0).await;
    f.client.request_sync(42).await.unwrap();
    let current = f.held_read(LIST_UPDATES).await;
    assert_eq!(f.row().1, service(311));
    f.finish_terminal(current).await;
    f.stop().await;
}
