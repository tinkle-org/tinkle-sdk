// Included only beside the private, fixed ACTIVE loopback fixture.
include!("../../../../scripts/fixtures/recipient-admission.rs");
include!("../../../../scripts/fixtures/recipient-call-reads.rs");
include!("../../../../scripts/fixtures/recipient-catalog-reads.rs");
include!("../../../../scripts/fixtures/recipient-private-reads.rs");
include!("../../../../scripts/fixtures/recipient-room-reads.rs");
include!("../../../../scripts/fixtures/recipient-sender-reads.rs");
include!("../../../../scripts/fixtures/recipient-visual-reads.rs");
include!("../../../../scripts/fixtures/recipient-application.rs");

fn tags(changes: &[Change]) -> std::collections::BTreeSet<u32> {
    changes
        .iter()
        .map(|entry| {
            let wire = p::Update {
                change: Some(entry.clone()),
            }
            .encode_to_vec();
            prost::encoding::decode_key(&mut wire.as_slice()).unwrap().0
        })
        .collect()
}

pub(super) async fn run() {
    admission_cases().await;
    println!("admission, rollback and interrupted build checks passed");
    // Independent stores and peers. Waiting for real withdrawal retries
    // must not consume the other installation's recovery budget.
    let (mut settled, ()) =
        tokio::join!(application::exercise(), application::live_call_recovery());
    println!("live call withdrawal and interrupted group recovery passed");
    println!("cross-domain worker checks passed");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recipient.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let mut gate = Gateway::new();
    let (client, host, db) = initialized(path, store.clone(), &gate).await;
    assert_eq!(
        client.session_status().await.authorization,
        SessionAuthorization::Active
    );
    let identity = client
        .sqlite_storage()
        .unwrap()
        .authored_cache_identity()
        .unwrap();
    {
        let mut plan = gate.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.polls.is_empty());
        plan.on_cut = true;
    }
    let fresh = Mode::protected_fixture(&client, true, Some(identity.clone()));
    client.start_cloud(fresh).await.unwrap();
    for token in [b"cut".as_slice(), b"reset"] {
        if token == b"reset" {
            gate.page(
                &client,
                Page::ResetRequired(p::UpdateResetRequired {
                    baseline: Some(state(token)),
                }),
                &DOMAINS,
            )
            .await;
        }
        let held = gate.held(&DOMAINS).await;
        blocked(&client, &db, token, 1).await;
        assert!(matches!(committed(&db), Some((_, _, false, 0, 0))));
        assert!(gate.plan.lock().unwrap().polls.iter().all(|p| p != token));
        gate.release(held);
        caught_up(&client, &db, token).await;
    }

    // Real ListUpdates batch, not a row seed or a direct reducer call.
    let mut changes = hints();
    changes.push(Change::UserChanged(p::UserChanged { user_id: OWNER }));
    let account_tags = tags(&changes);
    // Keep discovery incomplete for one turn. This permits another poll
    // from the applied position while all four repair owners are held.
    gate.plan.lock().unwrap().split_discovery = true;
    gate.page(&client, complete(changes, b"repaired"), &DOMAINS)
        .await;
    let held = gate.held(&DOMAINS).await;
    let required = obligations(&db);
    blocked(&client, &db, b"repaired", 2).await;
    assert!(!obligations(&db).is_empty());
    {
        let mut plan = gate.plan.lock().unwrap();
        assert!(plan.polls.iter().any(|p| p == b"repaired"));
        assert!(plan.pages.is_empty()); // unchanged terminal response
        assert_eq!(obligations(&db), required);
        assert_eq!(progress(&db).1, 2);
        plan.split_discovery = false;
    }
    gate.release(held);
    caught_up(&client, &db, b"repaired").await;
    settled.extend(account_tags);
    assert_eq!(
        settled,
        (1..=78)
            .filter(|tag| !matches!(tag, 52 | 53 | 55 | 58 | 59))
            .collect()
    );
    println!("73 distinct durable tags settled; five live or restricted tags refused");
    assert_eq!(gate.plan.lock().unwrap().cuts, 1);
    client.stop().await;
    host.close().await;
    drop((client, gate, db));

    // Hold the first restart poll outside the SDK. Subsequent requests use
    // the original gateway; its next poll is the barrier for the late reply.
    let gate = Gateway::new();
    let next = gate.intercept.clone();
    let (proxy, mut requests): (Intercept, _) = mpsc::unbounded_channel();
    let (hold, held) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let mut first = Some(hold);
        while let Some((request, reply)) = requests.recv().await {
            if request.method == rpc::updatesservice::LIST_UPDATES {
                if let Some(tx) = first.take() {
                    assert!(tx.send((request, reply)).is_ok());
                    continue;
                }
            }
            assert!(next.send((request, reply)).is_ok());
        }
    });
    let (client, host, _) = restore_intercepted(path, store, false, Some(proxy)).await;
    let startup = client.subscribe_session_state().await.unwrap();
    review(&startup).await;
    startup.stop();
    assert!(!client.committed_sync_enabled());
    let db = rusqlite::Connection::open(path).unwrap();
    assert_eq!(progress(&db), (b"repaired".to_vec(), 0, 0));
    let mode = Mode::protected_fixture(&client, false, Some(identity));
    client.start_cloud(mode.clone()).await.unwrap();
    let (request, reply) = timeout(DEADLINE, held).await.unwrap().unwrap();
    let poll = p::ListUpdatesRequest::decode(request.payload.as_slice()).unwrap();
    assert_eq!(poll.after_checkpoint.as_ref(), b"repaired");
    assert_eq!(poll.limit, 32);
    let mgr = client.live_mgr().await.unwrap();
    let proof = mgr.cloud_admission.lock().unwrap().clone().unwrap();
    let caller = client.for_session_generation(client.session_generation().unwrap());
    assert!(proof.still_authorized(&caller));
    client.foreground_sync.send_replace(Mode::Scan);
    client.foreground_sync.send_replace(mode);
    assert!(!proof.still_authorized(&caller));
    let late = p::ListUpdatesResponse {
        result: Some(complete(hints(), b"late")),
    };
    assert!(reply.send(Some(late.encode_to_vec())).is_ok());
    until(async || !gate.plan.lock().unwrap().polls.is_empty()).await;
    caught_up(&client, &db, b"repaired").await;
    {
        let plan = gate.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.polls.iter().all(|p| p == b"repaired"));
    }
    drop((caller, mgr));
    client.stop().await;
    host.close().await;
    relay.abort();
    let _ = relay.await;
}
