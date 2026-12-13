use super::*;

#[tokio::test]
async fn community_scope_change_late_ack_and_exact_reopen() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("community.sqlite");
    let open = |namespace: &str| {
        let mut source = returning();
        if let TrustSource::Returning { trust, .. } = &mut source {
            trust.scope = namespace.into();
        }
        Client::new_sqlite(
            cfg.clone(),
            source,
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let frames = Arc::new(Mutex::new(Vec::new()));
    let peer = frames.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let barriers = (entered.clone(), release.clone());
    let hosts = tokio::spawn(async move {
        let mut hosts = vec![];
        for namespace in ["first", "other", "first"] {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            security.scope = namespace.as_bytes().to_vec();
            let peer = peer.clone();
            let bars = barriers.clone();
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let peer = peer.clone();
                        let bars = bars.clone();
                        async move {
                            let payload = match req.method.as_str() {
                                methods::accountservice::GET_SESSIONS => vec![],
                                methods::socialservice::SET_POST_LIKE => {
                                    let n = {
                                        let mut rows = peer.lock().unwrap();
                                        rows.push(req.payload.clone());
                                        rows.len()
                                    };
                                    if n == 1 {
                                        bars.0.notify_one();
                                        bars.1.notified().await;
                                    }
                                    vec![]
                                }
                                methods::messagesservice::DELETE_HISTORY => {
                                    let r = p::DeleteHistoryRequest::decode(req.payload.as_slice())
                                        .unwrap();
                                    assert_eq!(
                                        (r.target, r.max_id, r.revoke),
                                        (target(), 0, Some(false))
                                    );
                                    let n = {
                                        let mut rows = peer.lock().unwrap();
                                        rows.push(req.payload);
                                        rows.len()
                                    };
                                    p::DeleteHistoryResponse {
                                        success: true,
                                        operation_id: if n == 4 {
                                            "wrong".into()
                                        } else {
                                            r.operation_id
                                        },
                                        completed: (n != 5).then_some(n != 6),
                                        processed_count: 8,
                                        ..Default::default()
                                    }
                                    .encode_to_vec()
                                }
                                other => panic!("unexpected method {other}"),
                            };
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(payload)),
                                })),
                            }
                        }
                    },
                )
                .await
                .unwrap(),
            );
        }
        hosts
    });
    let first = open("first");
    first.set_principal_user_id(42).await;
    first.connect().await.unwrap();
    let send = first.set_publication_like(42, 17, true);
    tokio::pin!(send);
    tokio::select! { _=entered.notified()=>(), _=&mut send=>panic!("reply arrived early"), _=tokio::time::sleep(std::time::Duration::from_secs(10))=>panic!("no request") }
    assert!(first.set_publication_like(42, 17, false).await.is_err());
    first.set_principal_user_id(71).await;
    release.notify_one();
    assert!(send.await.is_err());
    first.close().await;
    let other = open("other");
    other.set_principal_user_id(42).await;
    other.connect().await.unwrap();
    other.set_publication_like(42, 17, true).await.unwrap();
    other.close().await;
    let back = open("first");
    back.set_principal_user_id(42).await;
    back.connect().await.unwrap();
    let _hosts = hosts.await.unwrap();
    assert!(back.set_publication_like(71, 17, true).await.is_err());
    assert!(matches!(
        back.set_publication_like(42, 17, false).await,
        Err(tinkle_sdk::SendError::Conflict)
    ));
    assert_eq!(frames.lock().unwrap().len(), 2);
    back.set_publication_like(42, 17, true).await.unwrap();
    let history = || back.delete_own_history(42, target().unwrap());
    assert!(history().await.is_err());
    assert!(matches!(
        history().await,
        Err(tinkle_sdk::SendError::Conflict)
    )); // Missing completed is not a receipt.
    assert_eq!(history().await.unwrap(), Some(8));
    assert_eq!(history().await.unwrap(), None);
    let rows = frames.lock().unwrap();
    assert_eq!(rows.len(), 7);
    assert_ne!(rows[0], rows[1]);
    assert_eq!(rows[0], rows[2]);
    assert_eq!(rows[3], rows[4]);
    assert_eq!(rows[4], rows[5]);
    assert_eq!(rows[5], rows[6]);
}
