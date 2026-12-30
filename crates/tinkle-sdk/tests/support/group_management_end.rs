//! Actual encrypted Returning RPCs with a durable SQLite journal; no endpoint or media setup.
use super::*;
use p::{group_call::State, room_query_target::Room};
use rusqlite::OptionalExtension;
use std::{path::PathBuf, time::Duration};
use syntra_core::ErrorCode;
use syntra_net::tcp::HostHandle;
use tinkle_sdk::group_membership::management::Management;

fn call(state: State, revision: u64, room: Room) -> p::GroupCall {
    p::GroupCall {
        group_call_id: 17,
        target: Some(p::RoomQueryTarget { room: Some(room) }),
        state: Some(match state {
            State::StartedAt(_) => State::StartedAt(time(101)),
            State::EndedAt(_) => State::EndedAt(time(102)),
            State::ScheduledFor(_) => State::ScheduledFor(time(103)),
            State::CancelledAt(_) => State::CancelledAt(time(102)),
        }),
        created_at: Some(time(100)),
        creator_user_id: 42,
        participants_revision: 1,
        media_kind: 2,
        settings: Some(Default::default()),
        revision,
        ..Default::default()
    }
}

fn live() -> p::GroupCall {
    call(State::StartedAt(Default::default()), 7, Room::ChatId(19))
}

fn ended() -> p::GroupCall {
    call(State::EndedAt(Default::default()), 8, Room::ChatId(19))
}

fn end() -> Command {
    Command::End {
        call: 17,
        revision: 7,
    }
}

async fn manage(c: &Client, channel: bool) -> Management {
    c.group_membership(42)
        .await
        .unwrap()
        .management(19, channel, LegacyCheck::RoomSlotEmpty)
        .await
        .unwrap()
}

struct EndPeer {
    call: Option<p::GroupCall>,
    chat: p::Chat,
    participant: Option<p::ChannelParticipant>,
    lookup_error: Option<ErrorCode>,
    hold_terminal_read: bool,
    ends: Vec<p::EndGroupCallRequest>,
    methods: Vec<String>,
}

impl Default for EndPeer {
    fn default() -> Self {
        Self {
            call: Some(live()),
            chat: p::Chat {
                chat_id: 19,
                owner_id: 42,
                chat_type: p::ChatType::Group as i32,
                ..Default::default()
            },
            participant: None,
            lookup_error: None,
            hold_terminal_read: false,
            ends: vec![],
            methods: vec![],
        }
    }
}

impl EndPeer {
    fn reply(&mut self, method: &str, body: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        if !matches!(
            method,
            methods::accountservice::GET_SESSIONS | methods::connectionservice::KEEP_ALIVE
        ) {
            self.methods.push(method.into());
        }
        Ok(match method {
            methods::messagesservice::GET_CHATS => {
                assert_eq!(p::GetChatsRequest::decode(body).unwrap().chat_ids, [19]);
                p::GetChatsResponse {
                    chats: vec![self.chat.clone()],
                }
                .encode_to_vec()
            }
            methods::channelsservice::GET_PARTICIPANT => {
                let r = p::GetParticipantRequest::decode(body).unwrap();
                assert_eq!((r.channel_id, r.user_id), (19, 42));
                p::GetParticipantResponse {
                    participant: self.participant.clone(),
                }
                .encode_to_vec()
            }
            m::GET_GROUP_CALL => {
                assert_eq!(
                    p::GetGroupCallRequest::decode(body).unwrap().group_call_id,
                    17
                );
                if let Some(e) = self.lookup_error {
                    return Err(e);
                }
                p::GetGroupCallResponse {
                    group_call: self.call.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::END_GROUP_CALL => {
                let r = p::EndGroupCallRequest::decode(body).unwrap();
                assert_eq!(r.group_call_id, 17);
                // End has neither an idempotency key nor a joined endpoint field.
                assert_eq!(body, r.encode_to_vec());
                self.ends.push(r);
                p::EndGroupCallResponse::default().encode_to_vec()
            }
            methods::accountservice::GET_SESSIONS => vec![],
            methods::connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(body).unwrap().sequence,
            }
            .encode_to_vec(),
            // Includes Join, private connection lookup, roster and all other mutations.
            path => panic!("unexpected RPC in unjoined End flow: {path}"),
        })
    }
}

struct Harness {
    _dir: tempfile::TempDir,
    path: PathBuf,
    listener: tokio::net::TcpListener,
    peer: Arc<Mutex<EndPeer>>,
    held: Arc<tokio::sync::Notify>,
}

impl Harness {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self {
            path: dir.path().join("end.sqlite"),
            _dir: dir,
            listener: tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
            peer: Arc::new(Mutex::new(EndPeer::default())),
            held: Arc::new(tokio::sync::Notify::new()),
        }
    }

    async fn connect(&self, source: TrustSource, owner: i64) -> (Client, HostHandle) {
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        if let TrustSource::Returning { trust, .. } = &source {
            security.scope = trust.scope.as_bytes().to_vec();
        }
        let c = Client::new_sqlite(
            support::config(self.listener.local_addr().unwrap()),
            source,
            Arc::new(tinkle_sdk::Storage::open(self.path.to_str().unwrap()).unwrap()),
        );
        c.set_principal_user_id(owner).await;
        let peer = self.peer.clone();
        let held = self.held.clone();
        let accept = async {
            support::accept_with_security(
                self.listener.accept().await.unwrap().0,
                security,
                move |req, _| {
                    let peer = peer.clone();
                    let held = held.clone();
                    async move {
                        let (result, hold) = {
                            let mut p = peer.lock().unwrap();
                            let result = p.reply(&req.method, &req.payload);
                            let hold = req.method == m::GET_GROUP_CALL && p.hold_terminal_read;
                            (result, hold)
                        };
                        if hold {
                            held.notify_one();
                            std::future::pending::<()>().await;
                        }
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(match result {
                                    Ok(bytes) => rpc_result::Outcome::Payload(bytes),
                                    Err(code) => {
                                        rpc_result::Outcome::Error(syntra_core::proto::RpcError {
                                            code: code as i32,
                                            message: "fixture refusal".into(),
                                        })
                                    }
                                }),
                            })),
                        }
                    }
                },
            )
            .await
            .unwrap()
        };
        let (host, connected) = tokio::join!(accept, c.connect());
        connected.unwrap();
        (c, host)
    }

    async fn wait_held(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.held.notified())
            .await
            .unwrap();
    }

    fn methods(&self) -> Vec<String> {
        self.peer.lock().unwrap().methods.clone()
    }

    async fn seed_legacy_end(&self, c: &Client) {
        // Establish the actual device namespace, then restore v1 evidence from an older writer.
        c.group_membership(42)
            .await
            .unwrap()
            .import("12345678-1234-4123-8123-123456789abc".into(), None, vec![])
            .await
            .unwrap();
        // Request::End(call=17), created_ms=1, shown_revision=7, no created_call.
        let bytes = [0x42_u8, 2, 8, 17, 0x28, 1, 0x30, 7];
        let db = rusqlite::Connection::open(&self.path).unwrap();
        assert_eq!(db.execute(
            "INSERT INTO group_management_v1 SELECT principal,device,0,19,1,? FROM group_membership_v1 WHERE principal='user:42'",
            [bytes.as_slice()],
        ).unwrap(), 1);
        assert!(manage(c, false).await.pending());
    }
}

fn management_revision(path: &std::path::Path) -> Option<i64> {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT revision FROM group_management_v1 WHERE principal='user:42' AND room=19",
            [],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
}

fn pending_bytes(path: &std::path::Path) -> Option<Vec<u8>> {
    rusqlite::Connection::open(path).unwrap().query_row(
        "SELECT pending FROM group_management_v1 WHERE principal='user:42' AND room=19 AND pending IS NOT NULL",
        [], |r| r.get(0),
    ).optional().unwrap()
}

#[tokio::test]
async fn end_rejects_all_new_calls_without_reading_or_staging() {
    let h = Harness::new().await;
    let (c, host) = h.connect(returning(), 42).await;
    for (id, revision) in [(0, 7), (-1, 7), (17, 0), (17, 6), (17, 7), (17, 8)] {
        let v = manage(&c, false).await;
        assert!(v
            .confirm(Command::End { call: id, revision })
            .await
            .is_err());
        assert!(!manage(&c, false).await.pending());
    }
    let mut wrong_id = live();
    wrong_id.group_call_id = 18;
    let mut unknown = live();
    unknown.state = None;
    for snapshot in [
        Some(wrong_id),
        Some(call(
            State::StartedAt(Default::default()),
            7,
            Room::ChatId(20),
        )),
        Some(call(
            State::StartedAt(Default::default()),
            7,
            Room::ChannelId(19),
        )),
        Some(call(
            State::ScheduledFor(Default::default()),
            7,
            Room::ChatId(19),
        )),
        Some(call(
            State::CancelledAt(Default::default()),
            7,
            Room::ChatId(19),
        )),
        Some(ended()),
        Some(call(
            State::StartedAt(Default::default()),
            0,
            Room::ChatId(19),
        )),
        Some(unknown),
        None,
    ] {
        let v = manage(&c, false).await;
        h.peer.lock().unwrap().call = snapshot.clone();
        assert!(v.confirm(end()).await.is_err(), "snapshot: {snapshot:?}");
        assert!(!manage(&c, false).await.pending());
    }
    assert!(h.peer.lock().unwrap().ends.is_empty());
    assert!(h.methods().is_empty());
    assert_eq!(management_revision(&h.path), None);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn end_rejects_locally_regardless_of_group_authority_or_legacy_check() {
    let h = Harness::new().await;
    let (c, host) = h.connect(returning(), 42).await;
    let original = h.peer.lock().unwrap().chat.clone();
    for (chat_id, owner_id, chat_type) in [(19, 81, 1), (20, 42, 1), (19, 42, 0), (19, 42, 999)] {
        h.peer.lock().unwrap().chat = original.clone();
        let v = manage(&c, false).await;
        h.peer.lock().unwrap().chat = p::Chat {
            chat_id,
            owner_id,
            chat_type,
            ..Default::default()
        };
        assert!(v.confirm(end()).await.is_err());
        assert!(!manage(&c, false).await.pending());
    }
    let group = c.group_membership(42).await.unwrap();
    assert!(group
        .management(19, false, LegacyCheck::Unknown)
        .await
        .unwrap()
        .confirm(end())
        .await
        .is_err());
    assert!(h.peer.lock().unwrap().ends.is_empty());
    assert!(h.methods().is_empty());
    assert_eq!(management_revision(&h.path), None);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn end_channel_rejects_even_owner_or_admin_with_call_scope() {
    use p::ChannelParticipantRole::{Admin, Member, Owner};
    for (role, user, scope) in [
        (Owner, 42, None),
        (Admin, 42, Some(true)),
        (Admin, 42, Some(false)),
        (Admin, 42, None),
        (Member, 42, Some(true)),
        (Owner, 81, Some(true)),
    ] {
        let h = Harness::new().await;
        {
            let mut peer = h.peer.lock().unwrap();
            peer.call = Some(call(
                State::StartedAt(Default::default()),
                7,
                Room::ChannelId(19),
            ));
        }
        let (c, host) = h.connect(returning(), 42).await;
        let v = manage(&c, true).await;
        h.peer.lock().unwrap().participant = Some(p::ChannelParticipant {
            user: Some(p::User {
                user_type: Some(p::user::UserType::Data(p::user::UserData {
                    id: user,
                    ..Default::default()
                })),
            }),
            role: role as i32,
            admin_scopes: scope.map(|manage_video_chats| p::ChatAdminScopes {
                manage_video_chats,
                ..Default::default()
            }),
            ..Default::default()
        });
        let result = v.confirm(end()).await;
        assert!(matches!(result, Err(tinkle_sdk::TinkleError::Codec(_))));
        assert!(h.peer.lock().unwrap().ends.is_empty());
        assert!(h.methods().is_empty());
        assert_eq!(management_revision(&h.path), None);
        assert!(!manage(&c, true).await.pending());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn end_without_join_rejects_duplicate_confirmations_without_mutation() {
    let h = Harness::new().await;
    let (c, host) = h.connect(returning(), 42).await;
    let v = manage(&c, false).await;
    let duplicate = manage(&c, false).await;
    assert!(h.methods().is_empty()); // Inspection is local only.
    assert!(matches!(
        v.confirm(end()).await,
        Err(tinkle_sdk::TinkleError::Codec(_))
    ));
    assert!(h.methods().is_empty());
    assert!(pending_bytes(&h.path).is_none());
    assert!(v.confirm(end()).await.is_err());
    assert!(duplicate.confirm(end()).await.is_err());
    assert!(h.peer.lock().unwrap().ends.is_empty());
    assert!(h.methods().is_empty());
    assert_eq!(management_revision(&h.path), None);
    assert!(c
        .group_membership(42)
        .await
        .unwrap()
        .selected()
        .await
        .unwrap()
        .is_none());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn end_live_or_unmatched_reads_never_clear_ambiguity_or_permit_a_second_end() {
    let h = Harness::new().await;
    let (c, host) = h.connect(returning(), 42).await;
    h.seed_legacy_end(&c).await;
    let original = pending_bytes(&h.path).unwrap();
    let mut wrong_id = ended();
    wrong_id.group_call_id = 18;
    let mut unknown = ended();
    unknown.state = None;
    for snapshot in [
        Some(live()),
        Some(call(
            State::StartedAt(Default::default()),
            8,
            Room::ChatId(19),
        )),
        Some(call(
            State::EndedAt(Default::default()),
            7,
            Room::ChatId(19),
        )),
        Some(call(
            State::EndedAt(Default::default()),
            6,
            Room::ChatId(19),
        )),
        Some(call(
            State::EndedAt(Default::default()),
            0,
            Room::ChatId(19),
        )),
        Some(call(
            State::EndedAt(Default::default()),
            8,
            Room::ChatId(20),
        )),
        Some(call(
            State::EndedAt(Default::default()),
            8,
            Room::ChannelId(19),
        )),
        Some(call(
            State::ScheduledFor(Default::default()),
            8,
            Room::ChatId(19),
        )),
        Some(call(
            State::CancelledAt(Default::default()),
            8,
            Room::ChatId(19),
        )),
        Some(wrong_id),
        Some(unknown),
        None,
    ] {
        h.peer.lock().unwrap().call = snapshot.clone();
        let v = manage(&c, false).await;
        assert!(v.pending());
        let before = h.methods().len();
        let revision = management_revision(&h.path);
        assert!(v.confirm(end()).await.is_err());
        assert_eq!(management_revision(&h.path), revision);
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        assert!(v.recover().await.is_err(), "snapshot: {snapshot:?}");
        assert_eq!(&h.methods()[before..], [m::GET_GROUP_CALL]);
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        assert!(v.recover().await.is_err()); // Evidence CAS consumes this handle, not the intent.
    }
    h.peer.lock().unwrap().call = Some(ended());
    let final_handle = manage(&c, false).await;
    assert_eq!(final_handle.recover().await.unwrap(), Outcome::Ended);
    assert!(pending_bytes(&h.path).is_none());
    assert!(final_handle.recover().await.is_err());
    assert!(h.peer.lock().unwrap().ends.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn end_refused_or_unavailable_recovery_retains_original_evidence() {
    for code in [
        ErrorCode::NotFound,
        ErrorCode::PermissionDenied,
        ErrorCode::Unauthenticated,
        ErrorCode::Unavailable,
    ] {
        let h = Harness::new().await;
        let (c, host) = h.connect(returning(), 42).await;
        h.seed_legacy_end(&c).await;
        let original = pending_bytes(&h.path).unwrap();
        let v = manage(&c, false).await;
        h.peer.lock().unwrap().lookup_error = Some(code);
        let before = h.methods().len();
        assert_eq!(v.recover().await.unwrap_err().code(), code);
        assert_eq!(&h.methods()[before..], [m::GET_GROUP_CALL]);
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        assert!(h.peer.lock().unwrap().ends.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn end_legacy_read_error_survives_reopen_without_retransmission() {
    for code in [ErrorCode::PermissionDenied, ErrorCode::Unavailable] {
        let h = Harness::new().await;
        let (c, host) = h.connect(returning(), 42).await;
        h.seed_legacy_end(&c).await;
        h.peer.lock().unwrap().lookup_error = Some(code);
        assert_eq!(
            manage(&c, false).await.recover().await.unwrap_err().code(),
            code
        );
        let original = pending_bytes(&h.path).unwrap();
        assert!(h.peer.lock().unwrap().ends.is_empty());
        c.close().await;
        host.close().await;
        drop(c);

        h.peer.lock().unwrap().lookup_error = None;
        let before = h.methods().len();
        let (c, host) = h.connect(returning(), 42).await;
        let v = manage(&c, false).await;
        assert!(v.pending());
        assert!(v.confirm(end()).await.is_err());
        assert!(v.recover().await.is_err());
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        h.peer.lock().unwrap().call = Some(ended());
        assert_eq!(
            manage(&c, false).await.recover().await.unwrap(),
            Outcome::Ended
        );
        assert_eq!(
            &h.methods()[before..],
            [m::GET_GROUP_CALL, m::GET_GROUP_CALL]
        );
        assert!(h.peer.lock().unwrap().ends.is_empty());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn end_legacy_terminal_evidence_reopens_with_only_one_terminal_query() {
    let h = Harness::new().await;
    let (c, host) = h.connect(returning(), 42).await;
    h.seed_legacy_end(&c).await;
    h.peer.lock().unwrap().call = Some(ended());
    assert!(pending_bytes(&h.path).is_some());
    host.close().await;
    c.close().await;
    drop(c);

    let before = h.methods().len();
    let (c, host) = h.connect(returning(), 42).await;
    let v = manage(&c, false).await;
    assert!(v.pending());
    assert_eq!(h.methods().len(), before);
    assert_eq!(v.recover().await.unwrap(), Outcome::Ended);
    assert_eq!(&h.methods()[before..], [m::GET_GROUP_CALL]);
    assert!(pending_bytes(&h.path).is_none());
    assert!(h.peer.lock().unwrap().ends.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn end_cancellation_and_lost_reply_reopen_are_query_only_and_scope_fenced() {
    // A cancelled or disconnected legacy recovery cannot discard or retransmit End.
    for stage in ["terminal_read", "disconnect"] {
        let h = Harness::new().await;
        h.peer.lock().unwrap().hold_terminal_read = true;
        let (c, host) = h.connect(returning(), 42).await;
        h.seed_legacy_end(&c).await;
        let v = Arc::new(manage(&c, false).await);
        let send_handle = v.clone();
        let send = tokio::spawn(async move { send_handle.recover().await });
        h.wait_held().await;
        let pending = manage(&c, false).await;
        assert!(pending.pending());
        assert!(v.confirm(end()).await.is_err());
        let original = pending_bytes(&h.path).unwrap();
        if stage == "disconnect" {
            host.close().await;
            assert!(tokio::time::timeout(Duration::from_secs(5), send)
                .await
                .unwrap()
                .unwrap()
                .is_err());
        } else {
            send.abort();
            assert!(send.await.unwrap_err().is_cancelled());
            host.close().await;
        }
        let before = h.methods().len();
        c.set_principal_user_id(81).await;
        assert!(pending.recover().await.is_err());
        assert!(v.confirm(end()).await.is_err());
        assert_eq!(h.methods().len(), before);
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        c.close().await;
        assert!(pending.recover().await.is_err());
        drop(c);
        {
            let mut p = h.peer.lock().unwrap();
            p.hold_terminal_read = false;
        }
        let mut other_source = returning();
        if let TrustSource::Returning { trust, .. } = &mut other_source {
            trust.scope.push('2');
        }
        let (other, other_host) = h.connect(other_source, 42).await;
        let scoped = manage(&other, false).await;
        assert!(!scoped.pending());
        assert!(scoped.recover().await.is_err());
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        other.close().await;
        other_host.close().await;

        let before = h.methods().len();
        let (c, host) = h.connect(returning(), 42).await;
        assert!(c.group_membership(81).await.is_err());
        assert!(!manage(&c, true).await.pending());
        let v = manage(&c, false).await;
        assert!(v.pending());
        assert_eq!(h.methods().len(), before); // Neither reconnect nor reopen recovers.
        assert!(v.confirm(end()).await.is_err());
        assert!(v.recover().await.is_err()); // Same live revision cannot prove rollback.
        assert_eq!(&h.methods()[before..], [m::GET_GROUP_CALL]);
        assert_eq!(pending_bytes(&h.path).unwrap(), original);
        assert!(manage(&c, false).await.confirm(end()).await.is_err());

        // Terminal recovery needs current read authority, not permission to send another End.
        h.peer.lock().unwrap().chat.owner_id = 81;
        h.peer.lock().unwrap().call = Some(ended());
        assert_eq!(
            manage(&c, false).await.recover().await.unwrap(),
            Outcome::Ended
        );
        assert_eq!(
            &h.methods()[before..],
            [m::GET_GROUP_CALL, m::GET_GROUP_CALL]
        );
        assert!(h.peer.lock().unwrap().ends.is_empty());
        assert!(pending_bytes(&h.path).is_none());

        let fenced = manage(&c, false).await;
        c.set_principal_user_id(81).await;
        assert!(fenced.confirm(end()).await.is_err());
        assert!(c.group_membership(81).await.is_err()); // Enrollment still belongs to 42.
        c.close().await;
        host.close().await;
    }
}
