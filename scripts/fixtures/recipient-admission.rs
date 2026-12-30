// These grants come only from the fixed local ACTIVE fixture. The peer
// supplies checkpoints, never continuity, database identity or policy.
async fn admission_cases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("original.sqlite");
    let path = path.to_str().unwrap();
    let store = Active::fixture();
    let mut gate = Gateway::new();
    let (client, host, db) = initialized(path, store.clone(), &gate).await;
    let identity = client
        .sqlite_storage()
        .unwrap()
        .authored_cache_identity()
        .unwrap();
    gate.plan.lock().unwrap().on_cut = true;
    let fresh = Mode::protected_fixture(&client, true, Some(identity.clone()));
    client.start_cloud(fresh.clone()).await.unwrap();
    let held = gate.held(&DOMAINS).await;
    blocked(&client, &db, b"cut", 1).await;
    assert_eq!(gate.plan.lock().unwrap().cuts, 1);
    assert!(gate.plan.lock().unwrap().polls.is_empty());
    let Mode::Deployment(grant) = fresh else {
        panic!("missing protected fixture");
    };
    assert!(!grant.claim_progress(false));
    assert!(grant.claim_progress(true));
    client.stop().await;
    host.close().await;
    gate.release(held);
    drop((client, gate));

    // Resume each interrupted build under a new Returning generation.
    // Withdrawing during reset must leave its baseline unpollable.
    for token in [b"cut".as_slice(), b"reset"] {
        let mut gate = Gateway::new();
        let (client, host) = gate.restore(path, store.clone()).await;
        let startup = client.subscribe_session_state().await.unwrap();
        review(&startup).await;
        startup.stop();
        let durable = progress(&db);
        assert_eq!(durable.0, token);
        assert_eq!(durable.1, 1);
        assert!(!client.committed_sync_enabled());
        let mode = Mode::protected_fixture(&client, false, Some(identity.clone()));
        client.start_cloud(mode).await.unwrap();
        caught_up(&client, &db, token).await;
        {
            let plan = gate.plan.lock().unwrap();
            assert_eq!(plan.cuts, 0);
            assert!(plan
                .reads
                .iter()
                .any(|m| m == rpc::messagesservice::GET_DIALOGS));
            assert!(!plan.polls.is_empty() && plan.polls.iter().all(|p| p == token));
        }
        if token == b"cut" {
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
            let mgr = client.live_mgr().await.unwrap();
            let proof = mgr.cloud_admission.lock().unwrap().clone().unwrap();
            let caller = client.for_session_generation(client.session_generation().unwrap());
            assert!(proof.still_authorized(&caller));
            gate.plan.lock().unwrap().reads.clear();
            client.foreground_sync.send_replace(Mode::Scan);
            assert!(!proof.still_authorized(&caller));
            gate.plan.lock().unwrap().hold.clear();
            for Held(_, reply) in held {
                assert!(reply.send(None).is_ok());
            }
            gate.release(Vec::new());
            // Independent account readers may refresh, but their late replies
            // cannot finish the recipient build on a scan-only pass.
            scan_finished(&client, &gate).await;
            let pending = progress(&db);
            assert_eq!((pending.0, pending.1), (b"reset".to_vec(), 1));
            assert!(gate.plan.lock().unwrap().polls.iter().all(|p| p == b"cut"));
        }
        client.stop().await;
        host.close().await;
    }

    // Even a settled view and valid recipient policy cannot suppress
    // discovery without the separate incremental policy.
    let gate = Gateway::new();
    let (client, host) = gate.restore(path, store.clone()).await;
    let mut mode = Mode::protected_fixture(&client, false, Some(identity.clone()));
    let Mode::Deployment(grant) = &mut mode else {
        panic!("missing protected fixture");
    };
    Arc::make_mut(grant).incremental_policy = None;
    assert!(mode.requires_fresh_scan());
    client.start_cloud(mode).await.unwrap();
    caught_up(&client, &db, b"reset").await;
    {
        let plan = gate.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan
            .reads
            .iter()
            .any(|m| m == rpc::messagesservice::GET_DIALOGS));
        assert!(!plan.polls.is_empty() && plan.polls.iter().all(|p| p == b"reset"));
    }
    client.stop().await;
    host.close().await;
    drop((client, gate));

    let lost = dir.path().join("lost.sqlite");
    let lost = lost.to_str().unwrap();
    for case in [
        "missing",
        "incompatible",
        "expired",
        "fresh",
        "wrong-db",
        "lost",
    ] {
        let original = committed(&db);
        let replacement = matches!(case, "wrong-db" | "lost");
        let gate = Gateway::new();
        let (client, host) = gate
            .restore(if replacement { lost } else { path }, store.clone())
            .await;
        match case {
            "missing" => client.start_foreground_sync().await.unwrap(),
            _ => {
                // A fresh grant would cut on the empty replacement if the
                // database fence failed. Existing continuity must not cut
                // even when bound to that replacement's actual identity.
                let mut mode = Mode::protected_fixture(
                    &client,
                    matches!(case, "fresh" | "wrong-db"),
                    (case != "lost").then(|| identity.clone()),
                );
                let Mode::Deployment(grant) = &mut mode else {
                    panic!("missing protected fixture");
                };
                match case {
                    "incompatible" => Arc::make_mut(grant).recipient_policy += 1,
                    "expired" => Arc::make_mut(grant).expires = Instant::now(),
                    _ => {}
                }
                client.start_cloud(mode).await.unwrap();
            }
        }
        scan_finished(&client, &gate).await;
        client.stop().await;
        host.close().await;
        let plan = gate.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0, "{case}");
        assert!(plan.polls.is_empty(), "{case}");
        assert_eq!(progress(&db), (b"reset".to_vec(), 0, 0));
        if replacement {
            assert!(original.is_some());
            assert_eq!(committed(&db), original);
        }
    }
}

async fn scan_finished(client: &Client, gate: &Gateway) {
    until(async || {
        client.cloud_sync_status().await == CloudSyncStatus::CaughtUp
            && gate
                .plan
                .lock()
                .unwrap()
                .reads
                .iter()
                .any(|m| m == rpc::messagesservice::GET_DIALOGS)
    })
    .await;
    assert!(matches!(*client.foreground_sync.borrow(), Mode::Scan));
    assert!(!client.committed_sync_enabled());
}
