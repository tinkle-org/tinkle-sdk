//! Drive individual encrypted pages before handing unfinished work to the real supervisor.
use super::*;
use crate::{
    enrollment::review_tests::{fixture_store, ReviewStore},
    sending::{actions::VisualAction, OutgoingJob, OutgoingState},
    session_review_tests::{review, support},
};
use p::{list_updates_response::Result as Reply, update::Change};
use rusqlite::Connection;
use std::sync::Mutex;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::methods::{
    accountservice as a, connectionservice, contactsservice as c, helpservice as h,
    messagesservice as m, socialservice, usersservice,
};
use tinkle_sdk_storage::preferences::Value;

const OWNER: &str = "user:42";
const HIDDEN: &str = "target:room:8";
const VISIBLE: &str = "target:room:7";
const JOB: &str = "mixed-photo";
const PRIOR: &[u8] = b"\xffprior\0";
const NEXT: &[u8] = b"\0next\xff";

fn message(target: &str, id: i64) -> p::Message {
    p::Message {
        target: Some(parse_target_key(target).unwrap()),
        message_id: id,
        from_id: 42,
        message: "fixture".into(),
        body_revision: Some(1),
        accept_seq: Some(id),
        ..Default::default()
    }
}

fn post(revision: u64) -> p::Post {
    p::Post {
        post_id: 7,
        author_id: 8,
        revision,
        like_count: revision,
        liked_by_me: true,
        published_at: Some(prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
        media: vec![p::SocialMedia {
            file_id: 71,
            kind: Some(p::social_media::Kind::Photo(p::ImageMetadata {
                width: 12,
                height: 8,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 2,
                    version: 1,
                }),
                ..Default::default()
            })),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn photo() -> p::EditChatPhotoRequest {
    p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id: i64::MAX,
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(9)),
        }),
    }
}

fn pending() -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        chat_id: 7,
        operation_id: i64::MAX,
        revision: 1,
        state: 1,
        ..Default::default()
    }
}

fn success() -> p::ChatPhotoUpdate {
    p::ChatPhotoUpdate {
        state: 3,
        revision: 3,
        photo_id: Some(12),
        reference_withheld: Some(false),
        retain_until: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
        ..pending()
    }
}

fn visual() -> Change {
    Change::ChatPhotoUpdateChanged(p::ChatPhotoUpdateChanged {
        chat_id: 7,
        operation_id: i64::MAX,
        revision: 3,
    })
}

fn mixed() -> Vec<Change> {
    vec![
        Change::ConfigurationChanged(Default::default()),
        visual(),
        Change::MessageAdded(p::MessageAdded {
            message: Some(message(VISIBLE, 61)),
        }),
        Change::PostLikesChanged(p::PostLikesChanged { post_id: 7 }),
        Change::ContentSettingsChanged(Default::default()),
        Change::ConversationAccessChanged(p::ConversationAccessChanged {
            target: Some(parse_target_key(HIDDEN).unwrap()),
        }),
        Change::MessageAdded(p::MessageAdded {
            message: Some(message(HIDDEN, 62)),
        }),
        visual(),
    ]
}

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        Ok(sc::Secret32::new([9; 32]))
    }
}

#[derive(Default)]
struct Peer {
    page: Option<Reply>,
    wrong_post: bool,
    calls: Vec<String>,
    polls: Vec<Vec<u8>>,
}

impl Peer {
    fn queue(&mut self, next: &[u8], changes: Vec<Change>) {
        assert!(self.page.is_none());
        self.page = Some(Reply::Complete(p::UpdateBatch {
            updates: changes
                .into_iter()
                .map(|change| p::Update {
                    change: Some(change),
                })
                .collect(),
            next_state: Some(p::UpdateState {
                checkpoint: next.to_vec().into(),
            }),
        }));
    }

    fn answer(&mut self, r: RpcRequest) -> Vec<u8> {
        self.calls.push(r.method.clone());
        let bytes = r.payload.as_slice();
        if let Some(reply) = super::empty_foreground_reply(&r.method, bytes) {
            return reply;
        }
        match r.method.as_str() {
            LIST_UPDATES => {
                let req = p::ListUpdatesRequest::decode(bytes).unwrap();
                assert_eq!(req.limit, LIMIT);
                self.polls.push(req.after_checkpoint.to_vec());
                let result = self.page.take().unwrap_or_else(|| {
                    Reply::CaughtUp(p::UpdateState {
                        checkpoint: req.after_checkpoint,
                    })
                });
                p::ListUpdatesResponse {
                    result: Some(result),
                }
                .encode_to_vec()
            }
            m::EDIT_CHAT_PHOTO => {
                assert_eq!(p::EditChatPhotoRequest::decode(bytes).unwrap(), photo());
                p::EditChatPhotoResponse {
                    photo_update: Some(pending()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_HISTORY => {
                let head = p::GetHistoryRequest {
                    target: Some(parse_target_key(HIDDEN).unwrap()),
                    limit: 1,
                    ..Default::default()
                };
                assert_eq!(p::GetHistoryRequest::decode(bytes).unwrap(), head);
                p::GetHistoryResponse {
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_CHAT_PHOTO_UPDATE => {
                let query = p::GetChatPhotoUpdateRequest {
                    chat_id: 7,
                    operation_id: i64::MAX,
                };
                assert_eq!(p::GetChatPhotoUpdateRequest::decode(bytes).unwrap(), query);
                p::GetChatPhotoUpdateResponse {
                    photo_update: Some(success()),
                    photo: None,
                }
                .encode_to_vec()
            }
            socialservice::GET_POST => {
                assert_eq!(p::GetPostRequest::decode(bytes).unwrap().post_id, 7);
                let mut result = post(4);
                if self.wrong_post {
                    result.post_id = 8;
                }
                p::GetPostResponse { post: Some(result) }.encode_to_vec()
            }
            a::GET_SESSIONS => p::GetSessionsResponse {
                sessions: vec![p::Session {
                    id: "12345678-1234-4234-8234-123456789abc".into(),
                    current: true,
                    active_date: 1,
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION => {
                p::GetBoostConfigurationResponse {
                    extra_shared_pins: 2,
                }
                .encode_to_vec()
            }
            h::GET_CONFIG => p::GetConfigResponse {
                expires: 307,
                ..Default::default()
            }
            .encode_to_vec(),
            h::GET_APP_CONFIG => p::GetAppConfigResponse {
                hash: 23,
                config: Some(Default::default()),
            }
            .encode_to_vec(),
            m::GET_DIALOGS | c::GET_CONTACTS | c::GET_BLOCKED | c::GET_SAVED => vec![],
            usersservice::GET_USER_COMPLETE => p::GetUserCompleteResponse {
                id: 42,
                name: Some("Owner".into()),
                phone_number: Some("+12025550148".into()),
                ..Default::default()
            }
            .encode_to_vec(),
            a::GET_PRIVACY => p::GetPrivacyResponse {
                setting: Some(p::PrivacySetting {
                    kind: p::GetPrivacyRequest::decode(bytes).unwrap().kind,
                    allow_value: crate::PrivacyAudience::Contacts as i32,
                    rules: vec![],
                }),
            }
            .encode_to_vec(),
            a::GET_NOTIFICATION_SETTINGS => p::GetNotificationSettingsResponse {
                settings: vec![p::NotificationSetting {
                    scope: 1,
                    preview: Some(true),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            a::GET_CONTENT_SETTINGS => p::GetContentSettingsResponse {
                settings: Some(Default::default()),
            }
            .encode_to_vec(),
            a::GET_PROFILE_PHOTOS => p::GetProfilePhotosResponse {
                gallery_revision: Some(1),
                selected_photo_id: Some(0),
                photos: vec![],
            }
            .encode_to_vec(),
            connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(bytes).unwrap().sequence,
            }
            .encode_to_vec(),
            other => panic!("unexpected RPC {other}"),
        }
    }
}

type Binding = (Arc<ReviewStore>, p::DeviceEnrollmentStatus);
struct Session {
    client: Client,
    reader: Client,
    host: syntra_net::tcp::HostHandle,
    peer: Arc<Mutex<Peer>>,
    db: Arc<Storage>,
    sql: Connection,
    pass: Pass,
    binding: Binding,
}

impl Session {
    async fn open(path: &str, binding: Option<Binding>) -> Self {
        let db = Arc::new(Storage::open(path).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        let binding = match binding {
            Some(binding) => binding,
            None => fixture_store(&client, 4_102_444_800).await,
        };
        let (store, status) = &binding;
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client
            .retirement
            .bind(support::trust(), status, store.clone(), false, false);
        client.arm_retirement_schedule().await;
        let peer = Arc::new(Mutex::new(Peer::default()));
        let shared = peer.clone();
        let mut security = support::server_security();
        security.mode = sc::Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let server = async {
            let (socket, _) = listener.accept().await.unwrap();
            support::accept_with_security(socket, security, move |r, _| {
                let payload = shared.lock().unwrap().answer(r);
                async move {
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
        let (connected, host) =
            timeout(PAGE_TIME, async { tokio::join!(client.connect(), server) })
                .await
                .unwrap();
        connected.unwrap();
        let stream = client.subscribe_session_state().await.unwrap();
        review(&stream).await;
        stream.stop();
        let reader = client.own_dialog_scope(42).await.unwrap();
        let pass = Pass {
            principal: OWNER.into(),
            id: rand::random(),
            incarnation: db.principal_cache_incarnation(OWNER).unwrap(),
        };
        pass.begin(&db).unwrap();
        Self {
            client,
            reader,
            host,
            peer,
            db,
            sql: Connection::open(path).unwrap(),
            pass,
            binding,
        }
    }

    async fn close(self) -> Binding {
        self.client.stop().await;
        let cuts = self.count(GET_UPDATE_STATE);
        self.host.close().await;
        assert_eq!(cuts, 0, "unexpected rebaseline");
        self.binding
    }

    fn count(&self, method: &str) -> usize {
        let peer = self.peer.lock().unwrap();
        peer.calls.iter().filter(|s| *s == method).count()
    }

    async fn page(
        &self,
        after: &[u8],
        next: &[u8],
        changes: Vec<Change>,
    ) -> Result<Step, TinkleError> {
        self.peer.lock().unwrap().queue(next, changes);
        // A pending refresh does not forbid polling. Never claim its scan finished.
        let result = self.reader.update_step(&self.pass, false).await;
        let mut peer = self.peer.lock().unwrap();
        assert!(peer.page.is_none());
        assert_eq!(std::mem::take(&mut peer.polls), [after]);
        result
    }

    fn job(&self) -> OutgoingJob {
        self.db
            .outgoing(OWNER, &self.client.cloud_namespace, JOB)
            .unwrap()
            .unwrap()
    }

    async fn cached_chat_body(&self) -> bool {
        let chat = self.client.chat(crate::ChatId::Room(8)).unwrap();
        chat.local_message(5).await.unwrap().messages[0].is_some()
    }

    async fn caught_up(&self, expected: &[u8]) {
        let manager = self.reader.live_mgr().await.unwrap();
        let mut status = manager.cloud_status.subscribe();
        let query = "SELECT checkpoint,pending,config,
                     (SELECT count(*) FROM recipient_account_work_v1) FROM recipient_updates_v1";
        timeout(Duration::from_secs(16), async {
            loop {
                status.borrow_and_update();
                if self.client.cloud_sync_status().await == Status::CaughtUp {
                    let progress: (Vec<u8>, i64, bool, i64) = self
                        .sql
                        .query_row(query, [], |r| {
                            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                        })
                        .unwrap();
                    if progress.0 == expected {
                        assert_eq!(progress, (expected.to_vec(), 0, false, 0));
                        return;
                    }
                }
                status.changed().await.unwrap();
            }
        })
        .await
        .expect("recipient supervisor did not finish repair");
    }

    async fn seed(&self) {
        for transition in [Transition::Cut(b"cut"), Transition::Scanned] {
            let pos = self.reader.position(&self.pass).await.unwrap();
            pos.commit(&self.db, transition, || true).unwrap();
        }
        let initial = Change::PostChanged(p::PostChanged {
            post: Some(post(1)),
        });
        let step = self.page(b"cut", PRIOR, vec![initial]).await.unwrap();
        assert!(matches!(step, Step::Scan));
        assert!(self.post_visible(1));
        let ops =
            crate::cache_projector::project_message_to_ops(HIDDEN, &message(HIDDEN, 5)).unwrap();
        for owner in [OWNER, "user:43"] {
            let held = self.db.capture_message_scope(owner, HIDDEN).unwrap();
            self.db
                .apply_journal_page_with_scope(owner, HIDDEN, &ops, 31, &held)
                .unwrap();
            assert_eq!(self.db.cached_message_ids(owner, HIDDEN).unwrap(), [5]);
        }
        assert!(self.cached_chat_body().await);
        let scope = crate::client::self_profile::account_scope(&self.reader, 42)
            .await
            .unwrap();
        let snap = self.db.preference_snapshot(OWNER, &scope).unwrap();
        let old = Value {
            slot: 10,
            payload: vec![1],
            gallery_revision: None,
        };
        self.db.commit_preferences(&snap, "old", &[old]).unwrap();
        let account = self.client.account();
        let pref = account.local_sensitive_content(42).await.unwrap().unwrap();
        assert_eq!(pref.value, crate::SensitiveContentPreference::Enabled);
        let sending = self.client.sending();
        let command = || VisualAction::EditChatPhoto(photo());
        let job = sending
            .enqueue_visual_action(42, JOB.into(), command())
            .await
            .unwrap();
        let receipt = sending
            .dispatch_visual_action(42, JOB.into(), job.revision, command())
            .await
            .unwrap();
        assert_eq!(receipt.state, OutgoingState::ActionPending);
        assert_eq!(receipt.revision, 2);
        assert_eq!(self.count(m::EDIT_CHAT_PHOTO), 1);
    }

    fn post_visible(&self, revision: u64) -> bool {
        let query = "SELECT revision=?1 AND liked AND likes=?1 AND session IS NOT NULL
            FROM publication_views_v1 WHERE principal='user:42' AND kind=2 AND item=7";
        self.sql
            .query_row(query, [revision.to_be_bytes()], |r| r.get(0))
            .unwrap()
    }

    async fn assert_quarantined(&self) {
        assert_eq!(self.db.cached_message_ids("user:43", HIDDEN).unwrap(), [5]);
        assert_eq!(self.db.load_journal(OWNER, HIDDEN).unwrap(), Some(31));
        let ids = self.db.cached_message_ids(OWNER, HIDDEN).unwrap();
        assert!(ids.is_empty());
        assert!(!self.cached_chat_body().await);
        assert!(!self.db.stream_state(OWNER, HIDDEN).unwrap().valid);
    }

    async fn withdrawn(&self) -> Position {
        self.assert_quarantined().await;
        self.account_withdrawn().await
    }

    async fn account_withdrawn(&self) -> Position {
        let account = self.client.account();
        let pref = account.local_sensitive_content(42).await.unwrap();
        assert!(pref.is_none());
        let pos = self.reader.position(&self.pass).await.unwrap();
        let repair = pos.account_repair(&self.db).unwrap();
        assert_eq!(repair, (false, true, false, false));
        assert!(pos.pending() == Pending::Refresh);
        pos
    }

    async fn rolled_back(&self, before: &OutgoingJob) {
        let pos = self.withdrawn().await;
        assert!(pos.partial());
        self.no_positives(&pos, before).await;
    }

    async fn no_positives(&self, pos: &Position, before: &OutgoingJob) {
        assert_eq!(pos.checkpoint(), Some(PRIOR));
        assert!(!pos.demand().config);
        let ids = self.db.cached_message_ids(OWNER, VISIBLE).unwrap();
        assert!(ids.is_empty());
        assert!(&self.job() == before, "rolled-back job changed");
        let evidence = self.db.outgoing_action_evidence(OWNER, &before.source, JOB);
        assert!(evidence.unwrap() == Some(pending().encode_to_vec()));
        let query = "SELECT revision=X'0000000000000001' AND session IS NULL
            AND likes IS NULL AND liked IS NULL FROM publication_views_v1 WHERE kind=2 AND item=7";
        let withheld: bool = self.sql.query_row(query, [], |r| r.get(0)).unwrap();
        assert!(withheld);
        assert!(self.client.cloud_config(42).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn blocked_page_withdraws_only_valid_message_removals_across_reopen_and_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let s = Session::open(path, None).await;
    s.seed().await;
    let before = s.job();
    let photo = p::Message {
        media: Some(p::Media {
            media: Some(p::media::Media::Photo(p::Photo {
                file_id: 91,
                ..Default::default()
            })),
        }),
        ..message(VISIBLE, 5)
    };
    let ops = crate::cache_projector::project_message_to_ops(VISIBLE, &photo).unwrap();
    for owner in [OWNER, "user:43"] {
        let held = s.db.capture_message_scope(owner, VISIBLE).unwrap();
        s.db.apply_journal_page_with_scope(owner, VISIBLE, &ops, 31, &held)
            .unwrap();
    }
    let chat = s.client.chat(crate::ChatId::Room(7)).unwrap();
    assert!(chat.local_message(5).await.unwrap().messages[0].is_some());
    assert_eq!(s.db.file_refcount(OWNER, "", 91).unwrap(), 1);
    drop(chat);

    let removal = |message_id, scope| p::MessageRemoval {
        message_id,
        scope,
        message_revision: Some(1),
    };
    let removed = |target, removals| {
        Change::MessagesRemoved(p::MessagesRemoved {
            target: Some(parse_target_key(target).unwrap()),
            removals,
        })
    };
    let mut page = mixed();
    page.push(removed(HIDDEN, vec![removal(5, 1)]));
    page.push(removed(VISIBLE, vec![removal(5, 2)]));
    page.push(Change::MessageAdded(p::MessageAdded {
        message: Some(photo),
    }));
    let mut blocked = page.clone();
    // A malformed sibling cannot authorize even the well-formed prefix of its list.
    blocked.insert(0, removed(VISIBLE, vec![removal(61, 1), removal(62, 0)]));
    let check = async |s: &Session| {
        let chat = s.client.chat(crate::ChatId::Room(7)).unwrap();
        assert!(chat.local_message(5).await.unwrap().messages[0].is_none());
        assert_eq!(s.db.file_refcount(OWNER, "", 91).unwrap(), 0);
        assert_eq!(s.db.file_refcount("user:43", "", 91).unwrap(), 1);
        assert_eq!(s.db.cached_message_ids("user:43", VISIBLE).unwrap(), [5]);
        assert_eq!(s.db.load_journal(OWNER, VISIBLE).unwrap(), Some(31));
        assert!(s.db.stream_state(OWNER, VISIBLE).unwrap().valid);
        let query = "SELECT count(*) FROM message_tombstones WHERE principal=? AND message_id=5";
        assert_eq!(
            s.sql
                .query_row(query, [OWNER], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
        s.rolled_back(&before).await;
        assert_eq!(s.count(m::GET_HISTORY), 0);
    };
    let result = s.page(PRIOR, NEXT, blocked.clone()).await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    check(&s).await;
    let binding = s.close().await;
    let s = Session::open(path, Some(binding)).await;
    check(&s).await;
    let result = s.page(PRIOR, NEXT, blocked).await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    check(&s).await;

    assert!(matches!(s.page(PRIOR, NEXT, page).await, Ok(Step::Rescan)));
    assert_eq!(s.withdrawn().await.checkpoint(), Some(NEXT));
    assert_eq!(s.db.cached_message_ids(OWNER, VISIBLE).unwrap(), [61]);
    assert_eq!(s.db.file_refcount(OWNER, "", 91).unwrap(), 0);
    s.close().await;
}

#[tokio::test]
async fn invalid_sibling_still_withdraws_chat_account_and_post_at_previous_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let s = Session::open(path, None).await;
    s.seed().await;
    let before = s.job();
    let mut page = mixed();
    page.insert(2, Change::PrivacyChanged(p::PrivacyChanged { kind: 0 }));
    let hints = s.client.session_generation().unwrap().cloud.hints();
    let step = s.page(PRIOR, NEXT, page).await;
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    s.rolled_back(&before).await;
    assert!(!hints.has_changed().unwrap());
    for method in [
        m::GET_HISTORY,
        m::GET_CHAT_PHOTO_UPDATE,
        socialservice::GET_POST,
    ] {
        assert_eq!(s.count(method), 0, "{method}");
    }
    let binding = s.close().await;
    let s = Session::open(path, Some(binding)).await;
    s.rolled_back(&before).await;
    s.close().await;
}

#[tokio::test]
async fn wrong_post_withdraws_unrepaired_preferences_without_chat_quarantine_across_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let s = Session::open(path, None).await;
    s.seed().await;
    let before = s.job();
    let scope = crate::client::self_profile::account_scope(&s.reader, 42)
        .await
        .unwrap();
    let privacy = [4, 5].map(|slot| Value {
        slot,
        payload: p::PrivacySetting {
            kind: i32::from(slot),
            allow_value: crate::PrivacyAudience::Contacts as i32,
            rules: vec![],
        }
        .encode_to_vec(),
        gallery_revision: None,
    });
    let snap = s.db.preference_snapshot(OWNER, &scope).unwrap();
    s.db.commit_preferences(&snap, "old", &privacy).unwrap();
    let snap = s.db.preference_snapshot(OWNER, &scope).unwrap();
    assert!(snap.entry(4).unwrap().payload().is_some());
    let changes = vec![
        Change::ContentSettingsChanged(Default::default()),
        Change::PrivacyChanged(p::PrivacyChanged { kind: 4 }),
        Change::ConfigurationChanged(Default::default()),
        visual(),
        Change::PostChanged(p::PostChanged {
            post: Some(post(3)),
        }),
        Change::PostLikesChanged(p::PostLikesChanged { post_id: 7 }),
    ];
    let check = async |session: &Session| {
        let query = "SELECT count(*) FROM conversation_quarantine WHERE principal='user:42'";
        let hidden: i64 = session.sql.query_row(query, [], |r| r.get(0)).unwrap();
        assert_eq!(hidden, 0);
        assert!(session.cached_chat_body().await);
        assert!(session.db.stream_state(OWNER, HIDDEN).unwrap().valid);
        assert_eq!(session.count(m::GET_HISTORY), 0);
        let snap = session.db.preference_snapshot(OWNER, &scope).unwrap();
        assert!(snap.entry(5).unwrap().payload() == Some(privacy[1].payload.as_slice()));
        for slot in [4, 10] {
            assert!(snap.entry(slot).unwrap().payload().is_none());
        }
        let query = "SELECT count(*) FROM recipient_account_work_v1 w
            JOIN recipient_account_scope_v1 USING(principal,deployment)
            JOIN account_preferences_v1 p USING(principal,scope)
            WHERE w.principal='user:42' AND w.kind=4 AND w.selector IN (4,10)
              AND w.selector=p.slot AND w.revision=p.revision AND p.payload IS NULL";
        let due: i64 = session.sql.query_row(query, [], |r| r.get(0)).unwrap();
        assert_eq!(due, 2);
        session.account_withdrawn().await
    };
    s.peer.lock().unwrap().wrong_post = true;
    let hints = s.client.session_generation().unwrap().cloud.hints();
    let result = s.page(PRIOR, NEXT, changes.clone()).await;
    assert!(matches!(result, Err(TinkleError::Codec(_))));
    assert_eq!(s.count(m::GET_CHAT_PHOTO_UPDATE), 1);
    assert_eq!(s.count(socialservice::GET_POST), 1);
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 1);
    assert!(!hints.has_changed().unwrap());
    let pos = check(&s).await;
    assert!(pos.partial());
    s.no_positives(&pos, &before).await;
    let binding = s.close().await;

    let s = Session::open(path, Some(binding)).await;
    let pos = check(&s).await;
    assert!(pos.partial());
    s.no_positives(&pos, &before).await;
    assert!(matches!(
        s.reader.finish_recipient_scan(pos).await,
        Err(TinkleError::CursorStore(_))
    ));
    let step = s.page(PRIOR, NEXT, changes).await.unwrap();
    assert!(matches!(step, Step::Rescan));
    let pos = check(&s).await;
    assert_eq!(pos.checkpoint(), Some(NEXT));
    assert!(!pos.partial() && pos.demand().config);
    assert!(s.post_visible(4));
    let job = s.job();
    assert_eq!(job.state, OutgoingState::ActionSucceeded);
    assert_eq!(job.revision, before.revision + 1);
    assert_eq!(s.count(m::GET_CHAT_PHOTO_UPDATE), 1);
    assert_eq!(s.count(socialservice::GET_POST), 1);
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0);
    s.close().await;
}

#[tokio::test]
async fn failed_account_withdrawal_still_quarantines_chat_and_withholds_post() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let s = Session::open(path, None).await;
    s.seed().await;
    let before = s.job();
    let abort = "CREATE TRIGGER fail_account BEFORE UPDATE OF payload ON account_preferences_v1
        WHEN OLD.principal='user:42' AND OLD.slot=10 AND OLD.payload IS NOT NULL AND NEW.payload IS NULL
        BEGIN SELECT RAISE(ABORT,'account withdrawal'); END;";
    s.sql.execute_batch(abort).unwrap();
    let result = s.page(PRIOR, NEXT, mixed()).await;
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    let pos = s.reader.position(&s.pass).await.unwrap();
    assert!(!pos.account_repair(&s.db).unwrap().1);
    s.assert_quarantined().await;
    s.no_positives(&pos, &before).await;
    assert_eq!(s.count(m::GET_HISTORY), 0);
    assert_eq!(s.count(m::GET_CHAT_PHOTO_UPDATE), 0);
    assert_eq!(s.count(socialservice::GET_POST), 0);
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 1);
    s.sql.execute_batch("DROP TRIGGER fail_account").unwrap();
    let binding = s.close().await;

    let s = Session::open(path, Some(binding)).await;
    s.assert_quarantined().await;
    let pos = s.reader.position(&s.pass).await.unwrap();
    s.no_positives(&pos, &before).await;
    let step = s.page(PRIOR, NEXT, mixed()).await.unwrap();
    assert!(matches!(step, Step::Rescan));
    let pos = s.withdrawn().await;
    assert_eq!(pos.checkpoint(), Some(NEXT));
    assert!(s.post_visible(4));
    assert_eq!(s.job().state, OutgoingState::ActionSucceeded);
    assert_eq!(s.job().revision, before.revision + 1);
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0);
    s.close().await;
}

#[tokio::test]
async fn publication_write_failure_must_not_skip_independent_withdrawals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let s = Session::open(path.to_str().unwrap(), None).await;
    s.seed().await;
    let before = s.job();
    let abort = "CREATE TRIGGER fail_post BEFORE UPDATE OF session ON publication_views_v1
        WHEN OLD.item=7 AND OLD.session IS NOT NULL AND NEW.session IS NULL
        BEGIN SELECT RAISE(ABORT,'post withdrawal'); END;";
    s.sql.execute_batch(abort).unwrap();
    let result = s.page(PRIOR, NEXT, mixed()).await;
    let pos = s.reader.position(&s.pass).await.unwrap();
    let repair = pos.account_repair(&s.db).unwrap();
    let account = s.client.account();
    let pref = account.local_sensitive_content(42).await.unwrap();
    let readable = s.cached_chat_body().await;
    let valid = s.db.stream_state(OWNER, HIDDEN).unwrap().valid;
    let untouched = s.db.cached_message_ids(OWNER, VISIBLE).unwrap();
    let after = s.job();
    let submissions = s.count(m::EDIT_CHAT_PHOTO);
    s.close().await;
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    assert_eq!(pos.checkpoint(), Some(PRIOR));
    assert!(!pos.demand().config && untouched.is_empty());
    assert!(after == before, "failed withdrawal changed the job");
    assert_eq!(submissions, 1);
    assert_eq!(
        (!readable, !valid, pref.is_none(), repair.1),
        (true, true, true, true),
        "chat evicted, stream invalidated, content withheld, preference repair due"
    );
}

#[tokio::test]
async fn checkpoint_abort_retries_mixed_page_then_reopens_for_repair_without_resubmission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let s = Session::open(path, None).await;
    s.seed().await;
    let before = s.job();
    let hints = s.client.session_generation().unwrap().cloud.hints();
    // Fail only at the checkpoint write, with all three positives already in the transaction.
    let abort = "CREATE TRIGGER fail_mixed BEFORE UPDATE OF checkpoint ON recipient_updates_v1
        WHEN NEW.config=1 AND EXISTS(SELECT 1 FROM messages WHERE message_id=61)
          AND EXISTS(SELECT 1 FROM outgoing_jobs WHERE job_id='mixed-photo' AND revision=3)
          AND EXISTS(SELECT 1 FROM publication_views_v1 WHERE item=7 AND likes=X'0000000000000004')
        BEGIN SELECT RAISE(ABORT,'mixed checkpoint'); END;";
    s.sql.execute_batch(abort).unwrap();
    let step = s.page(PRIOR, NEXT, mixed()).await;
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    s.rolled_back(&before).await;
    assert!(!hints.has_changed().unwrap());
    for method in [
        m::GET_HISTORY,
        m::GET_CHAT_PHOTO_UPDATE,
        socialservice::GET_POST,
        m::EDIT_CHAT_PHOTO,
    ] {
        assert_eq!(s.count(method), 1, "{method}");
    }
    s.sql.execute_batch("DROP TRIGGER fail_mixed").unwrap();
    let binding = s.close().await;

    let s = Session::open(path, Some(binding)).await;
    s.rolled_back(&before).await;
    let hints = s.client.session_generation().unwrap().cloud.hints();
    let prior = *hints.borrow();
    let step = s.page(PRIOR, NEXT, mixed()).await.unwrap();
    assert!(matches!(step, Step::Rescan));
    assert_eq!(*hints.borrow(), prior + 1);
    let pos = s.withdrawn().await;
    assert_eq!(pos.checkpoint(), Some(NEXT));
    assert!(!pos.partial() && pos.demand().config);
    assert!(s.reader.finish_recipient_scan(pos).await.is_err());
    assert_eq!(s.db.cached_message_ids(OWNER, VISIBLE).unwrap(), [61]);
    assert_eq!(s.db.load_journal(OWNER, VISIBLE).unwrap(), None);
    assert!(s.post_visible(4));
    let settled = s.job();
    assert_eq!(settled.state, OutgoingState::ActionSucceeded);
    assert_eq!(settled.revision, before.revision + 1);
    assert!(settled.payload == before.payload);
    let evidence = s.db.outgoing_action_evidence(OWNER, &settled.source, JOB);
    assert!(evidence.unwrap() == Some(success().encode_to_vec()));
    let receipt = p::EditChatPhotoResponse::decode(&*settled.response).unwrap();
    assert!(receipt.success && receipt.updates.is_empty());
    assert_eq!(receipt.photo_update, Some(success()));
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0);
    assert_eq!(s.count(m::GET_CHAT_PHOTO_UPDATE), 1);
    assert_eq!(s.count(socialservice::GET_POST), 1);
    let binding = s.close().await;

    let s = Session::open(path, Some(binding)).await;
    let pos = s.withdrawn().await;
    assert_eq!(pos.checkpoint(), Some(NEXT));
    assert!(pos.demand().config);
    assert!(s.job() == settled, "receipt changed on reopen");
    assert!(s.post_visible(4));
    assert_eq!(s.db.cached_message_ids(OWNER, VISIBLE).unwrap(), [61]);
    s.client.start_committed_sync().await.unwrap();
    s.caught_up(NEXT).await;
    assert!(s.client.cloud_config(42).await.unwrap().unwrap().fresh);
    let config = s.db.config_slot(OWNER, &s.client.cloud_namespace).unwrap();
    let row = config.row.unwrap();
    let service = p::GetConfigResponse::decode(&*row.service).unwrap();
    let app = p::GetAppConfigResponse::decode(&*row.app_response).unwrap();
    assert_eq!((service.expires, app.hash), (307, 23));
    let account = s.client.account();
    let pref = account.local_sensitive_content(42).await.unwrap().unwrap();
    assert!(pref.fresh && pref.value == crate::SensitiveContentPreference::Disabled);
    assert!(s.job() == settled, "repair rewrote receipt");
    assert!(s.db.cached_message_ids(OWNER, HIDDEN).unwrap().is_empty());
    for method in [h::GET_CONFIG, h::GET_APP_CONFIG, a::GET_CONTENT_SETTINGS] {
        assert!(s.count(method) > 0, "{method}");
    }
    for method in [
        GET_UPDATE_STATE,
        m::EDIT_CHAT_PHOTO,
        m::GET_CHAT_PHOTO_UPDATE,
    ] {
        assert_eq!(s.count(method), 0, "{method}");
    }
    // The new viewer session needs an exact disclosure, not a second edit.
    assert_eq!(s.count(socialservice::GET_POST), 1);
    // A subsequent overlap may recheck the selector, but cannot apply the same receipt twice.
    let clock = || {
        let query = "SELECT clock FROM publication_views_v1 WHERE kind=2 AND item=7";
        s.sql.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap()
    };
    let before = clock();
    let overlap = Change::PostChanged(p::PostChanged {
        post: Some(post(4)),
    });
    let changes = vec![visual(), overlap];
    s.peer.lock().unwrap().queue(b"end", changes);
    s.client.request_sync(42).await.unwrap();
    s.caught_up(b"end").await;
    assert_eq!(s.peer.lock().unwrap().polls.first().unwrap(), NEXT);
    assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0);
    assert_eq!(s.count(m::GET_CHAT_PHOTO_UPDATE), 1);
    assert!(s.job() == settled, "overlap rewrote receipt");
    assert_eq!(clock(), before);
    let config = s.db.config_slot(OWNER, &s.client.cloud_namespace).unwrap();
    assert_eq!(config.row.unwrap().revision, row.revision);
    s.close().await;
}
