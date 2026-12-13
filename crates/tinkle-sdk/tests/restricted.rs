//! Single-attempt operations against a recording encrypted Returning peer.
#![cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]

#[allow(dead_code)]
#[path = "support/push_enrollment.rs"]
mod push_enrollment;
#[allow(dead_code)]
mod support;

use prost::Message;
use std::{sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome as Reply, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk::{
    restricted::{AcceptTerms, LiveCall, Outcome, PendingTerms, RestrictedHost, Room},
    Client, Enrollment, ErrorCode, InMemoryCursorStore, Storage, TrustSource,
};
use tinkle_sdk_schema::{
    methods::{self, callsservice as calls, helpservice as help},
    proto::{self as p, group_call::State, room_query_target::Room as Target},
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        if ctx.epoch == 1 && ctx.handle == [8; 8] {
            Ok(Secret32::new([9; 32]))
        } else {
            Err(secure_channel::Error::Authentication)
        }
    }
}

fn payload(value: impl Message) -> Reply {
    Reply::Payload(value.encode_to_vec())
}

fn refusal(code: ErrorCode) -> Reply {
    Reply::Error(RpcError {
        code: code as i32,
        message: "fixture refusal".into(),
    })
}

struct Peer {
    requests: mpsc::Receiver<(RpcRequest, oneshot::Sender<Reply>)>,
    host: syntra_net::tcp::HostHandle,
}

impl Peer {
    async fn connect(principal: i64) -> (Client, Self) {
        Self::open(principal, None).await
    }

    async fn open(principal: i64, storage: Option<Arc<Storage>>) -> (Client, Self) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = support::config(listener.local_addr().unwrap());
        let source = TrustSource::Returning {
            trust: support::trust(),
            enrollment: Enrollment::from_active_status([9; 32], &push_enrollment::status(42))
                .unwrap(),
        };
        let client = match storage {
            Some(db) => Client::new_sqlite(config, source, db),
            None => Client::new(config, source, InMemoryCursorStore::new()),
        };
        client.set_principal_user_id(principal).await;
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let (send, requests) = mpsc::channel(4);
        let accept = async {
            let stream = listener.accept().await.unwrap().0;
            support::accept_with_security(stream, security, move |req, _| {
                let send = send.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Reply::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => payload(p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }),
                        _ => {
                            let (reply, result) = oneshot::channel();
                            send.send((req, reply)).await.unwrap();
                            result
                                .await
                                .unwrap_or_else(|_| refusal(ErrorCode::Unavailable))
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            })
            .await
            .unwrap()
        };
        let (host, connected) = tokio::join!(accept, client.connect());
        connected.unwrap();
        (client, Self { requests, host })
    }

    async fn expect(&mut self, method: &str, body: impl Message) -> oneshot::Sender<Reply> {
        let (req, tx) = self.requests.recv().await.unwrap();
        assert_eq!(req.method, method);
        assert_eq!(req.payload, body.encode_to_vec());
        tx
    }

    async fn terms(&mut self, pending: Option<p::TermsOfService>) {
        let request = p::GetTermsOfServiceUpdateRequest {};
        self.expect(help::GET_TERMS_OF_SERVICE_UPDATE, request)
            .await
            .send(payload(p::GetTermsOfServiceUpdateResponse { pending }))
            .unwrap();
    }

    async fn document<'a>(&mut self, host: &'a RestrictedHost) -> PendingTerms<'a> {
        let (doc, ()) = tokio::join!(host.pending_terms_of_service(), self.terms(Some(terms())));
        doc.unwrap().unwrap()
    }

    async fn acceptance(&mut self) -> oneshot::Sender<Reply> {
        self.terms(Some(terms())).await;
        let request = p::AcceptTermsOfServiceRequest {
            terms_id: terms().id,
        };
        self.expect(help::ACCEPT_TERMS_OF_SERVICE, request).await
    }

    async fn group(&mut self, owner_id: i64) {
        let request = p::GetChatsRequest { chat_ids: vec![19] };
        self.expect(methods::messagesservice::GET_CHATS, request)
            .await
            .send(payload(p::GetChatsResponse {
                chats: vec![p::Chat {
                    chat_id: 19,
                    owner_id,
                    chat_type: p::ChatType::Group as i32,
                    ..Default::default()
                }],
            }))
            .unwrap();
    }

    async fn channel(&mut self, id: i64, role: p::ChannelParticipantRole, grant: bool) {
        let request = p::GetParticipantRequest {
            channel_id: 19,
            user_id: 42,
        };
        let member = p::ChannelParticipant {
            user: Some(p::User {
                user_type: Some(p::user::UserType::Data(p::user::UserData {
                    id,
                    ..Default::default()
                })),
            }),
            role: role as i32,
            admin_scopes: Some(p::ChatAdminScopes {
                manage_video_chats: grant,
                ..Default::default()
            }),
            ..Default::default()
        };
        self.expect(methods::channelsservice::GET_PARTICIPANT, request)
            .await
            .send(payload(p::GetParticipantResponse {
                participant: Some(member),
            }))
            .unwrap();
    }

    async fn call(&mut self, room: Target, state: State, revision: u64) {
        let request = p::GetGroupCallRequest { group_call_id: 17 };
        self.expect(calls::GET_GROUP_CALL, request)
            .await
            .send(payload(p::GetGroupCallResponse {
                group_call: Some(p::GroupCall {
                    group_call_id: 17,
                    target: Some(p::RoomQueryTarget { room: Some(room) }),
                    state: Some(state),
                    revision,
                    title: "Planning".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .unwrap();
    }

    async fn review<'a>(&mut self, host: &'a RestrictedHost, room: Room) -> LiveCall<'a> {
        let (review, ()) = tokio::join!(host.review_end_group_call(room, 17), async {
            match room {
                Room::Group(_) => {
                    self.group(42).await;
                    self.call(GROUP, live(), 7).await;
                }
                Room::Channel(_) => {
                    self.channel(42, p::ChannelParticipantRole::Owner, false)
                        .await;
                    self.call(CHANNEL, live(), 7).await;
                }
            }
        });
        review.unwrap()
    }

    async fn end(&mut self, reply: Reply) {
        let request = p::EndGroupCallRequest { group_call_id: 17 };
        self.expect(calls::END_GROUP_CALL, request)
            .await
            .send(reply)
            .unwrap();
    }

    async fn close(mut self, client: &Client) {
        client.close().await;
        self.host.close().await;
        assert!(
            self.requests.try_recv().is_err(),
            "unexpected RPC or replay"
        );
    }
}

fn terms() -> p::TermsOfService {
    p::TermsOfService {
        id: "Terms-v3".into(),
        url: "https://example.com/terms".into(),
        effective_date: "2026-02-20T12:00:00.000Z".into(),
    }
}

const WAIT: Duration = Duration::from_secs(5);
const GROUP: Target = Target::ChatId(19);
const CHANNEL: Target = Target::ChannelId(19);
const CONSENT: AcceptTerms<'static> = AcceptTerms {
    terms_id: "Terms-v3",
};
fn live() -> State {
    State::StartedAt(Default::default())
}
fn ended() -> State {
    State::EndedAt(Default::default())
}

#[tokio::test]
async fn owner_and_generation_are_required_even_after_review() {
    let (c, peer) = Peer::connect(81).await;
    assert!(RestrictedHost::opt_in(&c, 81).is_err());
    assert!(RestrictedHost::opt_in(&c, 42).is_err());
    peer.close(&c).await;

    let (c, mut peer) = Peer::connect(42).await;
    assert!(RestrictedHost::opt_in(&c, 81).is_err());
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        let doc = peer.document(&host).await;
        let call = peer.review(&host, Room::Group(19)).await;
        c.suspend().await;
        assert!(doc.accept_terms_of_service(CONSENT).await.is_err());
        assert!(call.confirm_end_group_call().await.is_err());
        assert!(RestrictedHost::opt_in(&c, 42).is_err());
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn consent_is_exact_and_cannot_follow_replaced_or_absent_terms() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        let (none, ()) = tokio::join!(host.pending_terms_of_service(), peer.terms(None));
        assert!(none.unwrap().is_none());
        let doc = peer.document(&host).await;
        assert_eq!(doc.id(), "Terms-v3");
        assert_eq!(doc.url(), terms().url);
        assert_eq!(doc.effective_date(), terms().effective_date);
        let wrong = AcceptTerms {
            terms_id: "terms-v3",
        };
        assert!(doc.accept_terms_of_service(wrong).await.is_err());
        for replacement in [
            None,
            Some(p::TermsOfService {
                id: "Terms-v4".into(),
                ..terms()
            }),
            Some(p::TermsOfService {
                url: "https://example.com/new".into(),
                ..terms()
            }),
            Some(p::TermsOfService {
                effective_date: "2026-03-20T12:00:00Z".into(),
                ..terms()
            }),
            Some(p::TermsOfService {
                id: " ".into(),
                ..terms()
            }),
        ] {
            let doc = peer.document(&host).await;
            let (result, ()) = tokio::join!(
                doc.accept_terms_of_service(CONSENT),
                peer.terms(replacement)
            );
            assert!(result.is_err());
        }
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn accept_terms_of_service_requires_positive_server_evidence_and_never_retries() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        for (reply, expected) in [
            (
                payload(p::AcceptTermsOfServiceResponse { accepted: true }),
                Outcome::Confirmed,
            ),
            (
                payload(p::AcceptTermsOfServiceResponse { accepted: false }),
                Outcome::Rejected,
            ),
            (refusal(ErrorCode::NotFound), Outcome::Rejected),
            (Reply::Payload(vec![8, 2]), Outcome::Uncertain),
            (refusal(ErrorCode::DeadlineExceeded), Outcome::Uncertain),
        ] {
            let doc = peer.document(&host).await;
            let (result, ()) = tokio::join!(doc.accept_terms_of_service(CONSENT), async {
                peer.acceptance().await.send(reply).unwrap();
            });
            assert_eq!(result.unwrap(), expected);
        }
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn late_acceptance_after_concurrent_denial_is_uncertain() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        let doc = peer.document(&host).await;
        let (result, ()) = tokio::join!(doc.accept_terms_of_service(CONSENT), async {
            let reply = peer.acceptance().await;
            let (denial, ()) = tokio::join!(host.pending_terms_of_service(), async {
                let request = p::GetTermsOfServiceUpdateRequest {};
                peer.expect(help::GET_TERMS_OF_SERVICE_UPDATE, request)
                    .await
                    .send(refusal(ErrorCode::PermissionDenied))
                    .unwrap();
            });
            assert!(denial.is_err());
            assert!(c.is_connected().await);
            reply
                .send(payload(p::AcceptTermsOfServiceResponse { accepted: true }))
                .unwrap();
        });
        assert_eq!(result.unwrap(), Outcome::Uncertain);
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn end_rechecks_owner_room_and_exact_live_revision_before_dispatch() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        for (owner, room, state, revision) in [
            (81, GROUP, live(), 7),
            (42, CHANNEL, live(), 7),
            (42, GROUP, live(), 8),
            (42, GROUP, State::ScheduledFor(Default::default()), 7),
            (42, GROUP, ended(), 7),
        ] {
            let review = peer.review(&host, Room::Group(19)).await;
            assert_eq!(review.id(), 17);
            assert_eq!(review.title(), "Planning");
            assert_eq!(review.revision(), 7);
            let (result, ()) = tokio::join!(review.confirm_end_group_call(), async {
                peer.group(owner).await;
                if owner == 42 {
                    peer.call(room, state, revision).await;
                }
            });
            assert!(result.is_err());
        }
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn end_group_call_requires_current_channel_management_and_newer_terminal_read() {
    use p::ChannelParticipantRole::{Admin, Member, Owner};
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        for (user, role, grant) in [(81, Owner, true), (42, Member, true), (42, Admin, false)] {
            let review = peer.review(&host, Room::Channel(19)).await;
            let (result, ()) = tokio::join!(
                review.confirm_end_group_call(),
                peer.channel(user, role, grant)
            );
            assert!(result.is_err());
        }
        for (room, state, rev, expected) in [
            (CHANNEL, live(), 8, Outcome::Uncertain),
            (CHANNEL, ended(), 7, Outcome::Uncertain),
            (GROUP, ended(), 8, Outcome::Uncertain),
            (CHANNEL, ended(), 8, Outcome::Confirmed),
        ] {
            let review = peer.review(&host, Room::Channel(19)).await;
            let (result, ()) = tokio::join!(review.confirm_end_group_call(), async {
                peer.channel(42, Admin, true).await;
                peer.call(CHANNEL, live(), 7).await;
                peer.end(payload(p::EndGroupCallResponse::default())).await;
                peer.call(room, state, rev).await;
            });
            assert_eq!(result.unwrap(), expected);
        }
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn end_refusal_is_distinct_from_lost_or_malformed_reply() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        for (reply, expected) in [
            (Reply::Payload(vec![0xff]), Outcome::Uncertain),
            (refusal(ErrorCode::Unavailable), Outcome::Uncertain),
            (refusal(ErrorCode::PermissionDenied), Outcome::Rejected),
        ] {
            let review = peer.review(&host, Room::Group(19)).await;
            let (result, ()) = tokio::join!(review.confirm_end_group_call(), async {
                peer.group(42).await;
                peer.call(GROUP, live(), 7).await;
                peer.end(reply).await;
            });
            assert_eq!(result.unwrap(), expected);
        }
        assert!(host.pending_terms_of_service().await.is_err());
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn retiring_connection_during_end_does_not_confirm_or_repeat_it() {
    let (c, mut peer) = Peer::connect(42).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        let review = peer.review(&host, Room::Group(19)).await;
        let (result, ()) = tokio::join!(review.confirm_end_group_call(), async {
            peer.group(42).await;
            peer.call(GROUP, live(), 7).await;
            let request = p::EndGroupCallRequest { group_call_id: 17 };
            let held = peer.expect(calls::END_GROUP_CALL, request).await;
            c.suspend().await;
            drop(held);
        });
        assert_eq!(result.unwrap(), Outcome::Uncertain);
    })
    .await
    .unwrap();
    peer.close(&c).await;
}

#[tokio::test]
async fn retained_end_is_neither_reissued_nor_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("management.sqlite");
    let storage = Storage::open(path.to_str().unwrap()).unwrap();
    let (c, mut peer) = Peer::open(42, Some(Arc::new(storage))).await;
    let host = RestrictedHost::opt_in(&c, 42).unwrap();
    timeout(WAIT, async {
        let review = peer.review(&host, Room::Group(19)).await;
        c.group_membership(42)
            .await
            .unwrap()
            .import("12345678-1234-4123-8123-123456789abc".into(), None, vec![])
            .await
            .unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        // Legacy End(call=17), created_ms=1, displayed revision 7.
        let evidence = [0x42_u8, 2, 8, 17, 0x28, 1, 0x30, 7];
        let inserted = db
            .execute(
                "INSERT INTO group_management_v1 SELECT principal,device,0,19,1,? FROM group_membership_v1",
                [evidence.as_slice()],
            )
            .unwrap();
        assert_eq!(inserted, 1);
        assert!(review.confirm_end_group_call().await.is_err());
        let retained: (i64, Vec<u8>) = db
            .query_row("SELECT revision,pending FROM group_management_v1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(retained, (1, evidence.to_vec()));
    })
    .await
    .unwrap();
    peer.close(&c).await;
}
