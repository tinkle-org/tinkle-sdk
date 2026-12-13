use super::*;
use methods::callsservice as m;
use tinkle_sdk::group_membership::management::{Command, LegacyCheck, Outcome};

#[path = "group_management_end.rs"]
mod end;

#[derive(Default)]
struct Peer {
    creates: Vec<p::CreateGroupCallRequest>,
    invites: Vec<p::InviteGroupCallParticipantsRequest>,
    cancels: usize,
    miss_lookup: bool,
}
impl Peer {
    fn response(&mut self, method: &str, body: &[u8]) -> Vec<u8> {
        match method {
            methods::messagesservice::GET_CHATS => p::GetChatsResponse {
                chats: vec![p::Chat {
                    chat_id: 19,
                    owner_id: 42,
                    chat_type: 1,
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            m::CREATE_GROUP_CALL => {
                self.creates
                    .push(p::CreateGroupCallRequest::decode(body).unwrap());
                self.miss_lookup = true;
                p::CreateGroupCallResponse {
                    group_call_id: 17,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_GROUP_CALL => {
                assert_eq!(
                    p::GetGroupCallRequest::decode(body).unwrap().group_call_id,
                    17
                );
                if std::mem::take(&mut self.miss_lookup) {
                    return vec![];
                }
                let (state, revision) = if self.cancels > 0 {
                    (p::group_call::State::StartedAt(Default::default()), 2)
                } else {
                    (p::group_call::State::ScheduledFor(Default::default()), 1)
                };
                p::GetGroupCallResponse {
                    group_call: Some(p::GroupCall {
                        group_call_id: 17,
                        target: self.creates[0].target,
                        revision,
                        state: Some(state),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::INVITE_GROUP_CALL_PARTICIPANTS => {
                self.invites
                    .push(p::InviteGroupCallParticipantsRequest::decode(body).unwrap());
                if self.invites.len() == 1 {
                    vec![]
                } else {
                    p::InviteGroupCallParticipantsResponse {
                        invitation_ids: vec![88],
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
            }
            m::CANCEL_SCHEDULED_GROUP_CALL => {
                assert_eq!(
                    p::CancelScheduledGroupCallRequest::decode(body)
                        .unwrap()
                        .group_call_id,
                    17
                );
                self.cancels += 1;
                self.miss_lookup = true;
                vec![]
            }
            methods::accountservice::GET_SESSIONS => vec![],
            path => panic!("unexpected RPC {path}"),
        }
    }
}

#[tokio::test]
async fn group_management_confirm_restart_race_and_stale_views() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let peer = Arc::new(Mutex::new(Peer::default()));
    let remote = peer.clone();
    let received = Arc::new(tokio::sync::Notify::new());
    let barrier = received.clone();
    let server = tokio::spawn(async move {
        let mut hosts = vec![];
        for connection in 0..3 {
            let mut security = support::server_security();
            if connection == 1 {
                security.scope.push(b'2');
            }
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            let peer = remote.clone();
            let barrier = barrier.clone();
            hosts.push(
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |req, _| {
                        let peer = peer.clone();
                        let barrier = barrier.clone();
                        async move {
                            let reply = peer.lock().unwrap().response(&req.method, &req.payload);
                            if connection == 0 && req.method == m::CREATE_GROUP_CALL {
                                barrier.notify_one();
                                std::future::pending::<()>().await;
                            }
                            Frame {
                                version: 1,
                                request_id: 1,
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(rpc_result::Outcome::Payload(reply)),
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
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calls.sqlite");
    let open = |source| {
        Client::new_sqlite(
            cfg.clone(),
            source,
            Arc::new(tinkle_sdk::Storage::open(path.to_str().unwrap()).unwrap()),
        )
    };
    let clear = LegacyCheck::RoomSlotEmpty;
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 123456;
    let create = move || Command::Create {
        scheduled_ms: Some(at),
    };
    {
        let c = open(returning());
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        let group = c.group_membership(42).await.unwrap();
        let fenced = group
            .management(19, false, LegacyCheck::Unknown)
            .await
            .unwrap();
        assert!(fenced.confirm(create()).await.is_err());
        let view = Arc::new(group.management(19, false, clear).await.unwrap());
        let cmd = view.clone();
        let send = tokio::spawn(async move { cmd.confirm(create()).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), received.notified())
            .await
            .unwrap();
        assert!(view.confirm(create()).await.is_err());
        let pending = group.management(19, false, clear).await.unwrap();
        assert!(pending.pending());
        c.stop().await;
        assert!(send.await.unwrap().is_err());
        let mut other = returning();
        if let TrustSource::Returning { trust, .. } = &mut other {
            trust.scope.push('2');
        }
        // A deployment change requires a new client. Even if the host reopens the same
        // file and the actor and enrollment tuple coincide, it must not see the old job.
        let c = open(other);
        c.set_principal_user_id(42).await;
        c.connect().await.unwrap();
        let other = c
            .group_membership(42)
            .await
            .unwrap()
            .management(19, false, clear)
            .await
            .unwrap();
        assert!(!other.pending());
        assert!(other.recover().await.is_err());
        assert!(pending.recover().await.is_err());
        c.stop().await;
    }
    let c = open(returning());
    c.set_principal_user_id(42).await;
    c.connect().await.unwrap();
    let _hosts = server.await.unwrap();
    let group = c.group_membership(42).await.unwrap();
    let view = || group.management(19, false, clear);
    assert!(!group.management(19, true, clear).await.unwrap().pending());
    // A newer writer's evidence is not ours to normalize and reissue with its original key.
    let db = rusqlite::Connection::open(&path).unwrap();
    let pending: Vec<u8> = db
        .query_row("SELECT pending FROM group_management_v1", [], |r| r.get(0))
        .unwrap();
    let mut newer = pending.clone();
    newer.extend([0x40, 1]); // unknown v1 evidence field
    db.execute("UPDATE group_management_v1 SET pending=?", [&newer])
        .unwrap();
    assert!(view().await.is_err());
    assert_eq!(peer.lock().unwrap().creates.len(), 1);
    db.execute("UPDATE group_management_v1 SET pending=?", [&pending])
        .unwrap();
    let uncertain = view().await.unwrap();
    assert!(uncertain.pending());
    assert!(uncertain.confirm(create()).await.is_err());
    assert_eq!(peer.lock().unwrap().creates.len(), 1); // Reopen, reconnect and reads did not replay.
    assert!(uncertain.recover().await.is_err()); // ID received, matching lookup missing.
    assert!(uncertain.recover().await.is_err()); // Cannot reuse the stale view.
    assert_eq!(
        view().await.unwrap().recover().await.unwrap(),
        Outcome::Scheduled
    );
    {
        let p = peer.lock().unwrap();
        assert_eq!(p.creates.len(), 2);
        assert_eq!(p.creates[0], p.creates[1]);
        let r = &p.creates[0];
        let ts = r.scheduled_for.unwrap();
        assert_eq!(ts.seconds * 1000 + i64::from(ts.nanos) / 1_000_000, at);
        assert!(r.settings.is_none() && r.title.is_empty());
        assert_eq!(r.idempotency_key.as_bytes()[14], b'7');
    }
    let invite = || Command::Invite {
        call: 17,
        user: 52,
        revision: 1,
    };
    assert!(view().await.unwrap().confirm(invite()).await.is_err());
    let confirmed = group
        .management(
            19,
            false,
            LegacyCheck::RoomAndInviteSlotsEmpty { call: 17, user: 52 },
        )
        .await
        .unwrap();
    assert!(confirmed.confirm(invite()).await.is_err());
    assert_eq!(
        view().await.unwrap().recover().await.unwrap(),
        Outcome::Invited(88)
    );
    {
        let p = peer.lock().unwrap();
        assert_eq!(p.invites.len(), 2);
        assert_eq!(p.invites[0], p.invites[1]);
        assert_eq!(p.invites[0].user_ids, [52]);
    }
    assert!(view()
        .await
        .unwrap()
        .confirm(Command::Cancel {
            call: 17,
            revision: 1
        })
        .await
        .is_err());
    let stale = view().await.unwrap();
    assert!(stale.pending());
    assert_eq!(
        view().await.unwrap().recover().await.unwrap(),
        Outcome::Live
    ); // Concurrent start won, no End or second Cancel.
    assert!(stale.recover().await.is_err());
    let old = view().await.unwrap();
    c.set_principal_user_id(81).await;
    assert!(old.confirm(create()).await.is_err());
    assert!(stale.recover().await.is_err());
    assert_eq!(peer.lock().unwrap().cancels, 1);
}
