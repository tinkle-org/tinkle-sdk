//! Hold encrypted replies while an independent connection inspects durable progress.
use super::*;
use crate::session_review_tests::support;
use p::{list_updates_response::Result as ResultPage, update::Change};
use std::sync::Mutex;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel as sc,
};
use tinkle_sdk_schema::methods::{accountservice as a, contactsservice as c, helpservice as h};
use tokio::sync::{mpsc, oneshot};

#[path = "configuration_barrier_tests.rs"]
mod barrier;
#[path = "configuration_tests/call_lists.rs"]
mod call_lists;
#[path = "configuration_tests/daily_tray.rs"]
pub(super) mod daily_tray;
#[path = "configuration_tests/gallery.rs"]
mod gallery;
#[path = "configuration_tests/group_calls.rs"]
mod group_calls;
#[path = "configuration_tests/ledger.rs"]
mod ledger;
#[path = "configuration_tests/pack_lists.rs"]
mod pack_lists;
#[path = "configuration_tests/privacy.rs"]
mod privacy;

pub(crate) fn empty_foreground_reply(method: &str, payload: &[u8]) -> Option<Vec<u8>> {
    match method {
        h::GET_UPDATE_INFO => {
            assert!(!p::GetUpdateInfoRequest::decode(payload)
                .unwrap()
                .source
                .is_empty());
            return Some(
                p::GetUpdateInfoResponse {
                    version: "1.0.0".into(),
                    url: "https://store.invalid".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        h::GET_COUNTRY_LIST => {
            assert!(p::GetCountryListRequest::decode(payload)
                .unwrap()
                .hash
                .is_none());
            return Some(
                p::GetCountryListResponse {
                    text_direction: "ltr".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        h::GET_TIMEZONE_LIST => {
            assert!(p::GetTimezoneListRequest::decode(payload)
                .unwrap()
                .hash
                .is_none());
            return Some(
                p::GetTimezoneListResponse {
                    text_direction: "ltr".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        h::GET_SUPPORT | h::GET_INVITE_TEXT | h::GET_TERMS_OF_SERVICE_UPDATE => {
            assert!(payload.is_empty());
            return Some(match method {
                h::GET_SUPPORT => p::GetSupportResponse {
                    url: "https://help.invalid".into(),
                    email: "info@help.invalid".into(),
                    phone: String::new(),
                }
                .encode_to_vec(),
                h::GET_INVITE_TEXT => p::GetInviteTextResponse {
                    message: "Join".into(),
                }
                .encode_to_vec(),
                _ => vec![],
            });
        }
        _ => {}
    }
    use tinkle_sdk_schema::methods::callsservice;
    if method == callsservice::LIST_GROUP_CALL_INVITATIONS {
        return Some(
            p::ListGroupCallInvitationsResponse {
                revision: 1,
                ..Default::default()
            }
            .encode_to_vec(),
        );
    }
    if method == callsservice::LIST_GROUP_CALLS {
        return Some(
            p::ListGroupCallsResponse {
                revision: 1,
                ..Default::default()
            }
            .encode_to_vec(),
        );
    }
    if method == tinkle_sdk_schema::methods::botsservice::LIST_OWNED_BOTS {
        assert!(payload.is_empty());
        return Some(p::ListOwnedBotsResponse::default().encode_to_vec());
    }
    if method == tinkle_sdk_schema::methods::paymentsservice::LIST_PAYMENTS {
        assert_eq!(
            payload,
            p::ListPaymentsRequest {
                limit: 100,
                cursor: Default::default()
            }
            .encode_to_vec()
        );
        return Some(Vec::new());
    }
    super::benefits_tests::empty_inventory_reply(method, payload)
        .or_else(|| super::stickers_tests::empty_library(method, payload))
        .or_else(|| super::calls_tests::empty_lists(method, payload))
        .or_else(|| daily_tray::empty_tray(method, payload))
}

const WAIT: Duration = Duration::from_secs(16);
const SESSION: &str = "12345678-1234-4234-8234-123456789abc";
struct Keys(u8);
impl sc::KeyStore for Keys {
    fn lookup(&self, context: &sc::Context) -> Result<sc::Secret32, sc::Error> {
        if context.handle != [self.0; 8] || context.epoch != 1 {
            return Err(sc::Error::Authentication);
        }
        Ok(sc::Secret32::new([9; 32]))
    }
}

fn state(bytes: &[u8]) -> p::UpdateState {
    p::UpdateState {
        checkpoint: bytes.to_vec().into(),
    }
}

fn batch(changes: Vec<Change>) -> ResultPage {
    ResultPage::Complete(p::UpdateBatch {
        updates: changes
            .into_iter()
            .map(|change| p::Update {
                change: Some(change),
            })
            .collect(),
        next_state: Some(state(b"next")),
    })
}

fn service(expires: i32) -> Vec<u8> {
    p::GetConfigResponse {
        expires,
        ..Default::default()
    }
    .encode_to_vec()
}

fn app() -> Vec<u8> {
    p::GetAppConfigResponse {
        hash: 0,
        config: Some(Default::default()),
    }
    .encode_to_vec()
}

#[derive(Default)]
struct Plan {
    page: Option<ResultPage>,
    hold_poll: bool,
    hold_account: Option<&'static str>,
    polls: Vec<Vec<u8>>,
    cuts: usize,
    hold: bool,
    sessions: bool,
    release_lists: bool,
    installed: bool,
    pack_lists: bool,
    recent: bool,
    calls: Option<call_lists::Catalog>,
    group_calls: Option<group_calls::Inbox>,
    tray: Option<daily_tray::Feed>,
    gallery: Option<p::GetProfilePhotosResponse>,
    ledger: Option<ledger::History>,
    privacy: Option<privacy::Source>,
    ordinary: bool,
    unread_head: bool,
    reads: Vec<String>,
}

impl Plan {
    fn answer(&mut self, r: &RpcRequest) -> Option<Vec<u8>> {
        use tinkle_sdk_schema::methods::{connectionservice, messagesservice, usersservice};
        let bytes = r.payload.as_slice();
        self.reads.push(r.method.clone());
        if let Some(source) = &mut self.privacy {
            if let Some(reply) = source.answer(r) {
                source.peer_requested |= r.method == usersservice::GET_USER_COMPLETE;
                return (source.gate != Some(r.method.as_str())).then_some(reply);
            }
        }
        if self.hold_account == Some(r.method.as_str()) {
            return None;
        }
        if self.pack_lists {
            if let Some(reply) = pack_lists::answer(r) {
                return Some(reply);
            }
        }
        if let Some(reply) = self.calls.as_mut().and_then(|catalog| catalog.answer(r)) {
            return Some(reply);
        }
        if let Some(reply) = self.group_calls.as_ref().and_then(|inbox| inbox.answer(r)) {
            return Some(reply);
        }
        if let Some(reply) = self.tray.as_mut().and_then(|feed| feed.answer(r)) {
            return Some(reply);
        }
        if let Some(reply) = self.ledger.as_ref().and_then(|history| history.answer(r)) {
            return Some(reply);
        }
        use super::stickers_tests::{detail, preview, view};
        use tinkle_sdk_schema::methods::stickersservice as stickers;
        match r.method.as_str() {
            stickers::GET_INSTALLED_PACKS if self.installed && bytes.is_empty() => {
                return Some(
                    p::GetInstalledPacksResponse {
                        packs: vec![preview(9, view(8, 1))],
                    }
                    .encode_to_vec(),
                );
            }
            stickers::GET_PACK if self.installed => {
                assert_eq!(bytes, p::GetPackRequest { pack_id: 9 }.encode_to_vec());
                return Some(
                    p::GetPackResponse {
                        pack: Some(detail()),
                    }
                    .encode_to_vec(),
                );
            }
            stickers::GET_STICKER_ASSETS if self.installed => {
                let exact = p::GetStickerAssetsRequest {
                    references: vec![
                        p::AssetReference {
                            asset_id: 2,
                            asset_version: 1,
                        },
                        p::AssetReference {
                            asset_id: 8,
                            asset_version: 1,
                        },
                    ],
                    ..Default::default()
                };
                assert_eq!(bytes, exact.encode_to_vec());
                return Some(
                    p::GetStickerAssetsResponse {
                        assets: vec![view(2, 1), view(8, 1)],
                    }
                    .encode_to_vec(),
                );
            }
            stickers::SAVE_RECENT_STICKER => {
                assert_eq!(
                    bytes,
                    p::SaveRecentStickerRequest {
                        sticker_id: 8,
                        unsave: false
                    }
                    .encode_to_vec()
                );
                self.recent = true;
                return Some(
                    p::SaveRecentStickerResponse {
                        success: true,
                        updates: vec![],
                    }
                    .encode_to_vec(),
                );
            }
            stickers::GET_RECENT_STICKERS if self.recent && bytes.is_empty() => {
                return Some(
                    p::GetRecentStickersResponse {
                        stickers: vec![view(8, 1)],
                    }
                    .encode_to_vec(),
                );
            }
            _ => {}
        }
        if let Some(reply) = empty_foreground_reply(&r.method, bytes) {
            return Some(reply);
        }
        Some(match r.method.as_str() {
            GET_UPDATE_STATE => {
                self.cuts += 1;
                p::GetUpdateStateResponse {
                    state: Some(state(
                        self.privacy.as_ref().map_or(b"cut".as_slice(), |s| s.cut),
                    )),
                }
                .encode_to_vec()
            }
            LIST_UPDATES => {
                let req = p::ListUpdatesRequest::decode(bytes).unwrap();
                assert_eq!(req.limit, LIMIT);
                self.polls.push(req.after_checkpoint.to_vec());
                if self.hold_poll {
                    return None;
                }
                p::ListUpdatesResponse {
                    result: Some(
                        self.page
                            .take()
                            .unwrap_or_else(|| ResultPage::CaughtUp(state(&req.after_checkpoint))),
                    ),
                }
                .encode_to_vec()
            }
            h::GET_CONFIG | h::GET_APP_CONFIG if self.hold => return None,
            messagesservice::GET_UNREAD_MENTIONS
            | GET_RECENT_REACTIONS
            | tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES => {
                return self.release_lists.then(Vec::new);
            }
            messagesservice::LIST_MESSAGE_CHANGES => p::ListMessageChangesResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            messagesservice::GET_HISTORY => p::GetHistoryResponse {
                more_available: Some(false),
                ..Default::default()
            }
            .encode_to_vec(),
            h::GET_CONFIG => service(300),
            tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION => {
                p::GetBoostConfigurationResponse {
                    extra_shared_pins: 2,
                }
                .encode_to_vec()
            }
            h::GET_APP_CONFIG => app(),
            a::GET_SESSIONS if self.sessions => return None,
            a::GET_SESSIONS => sessions(),
            messagesservice::GET_DIALOGS if self.unread_head => {
                let target = Some(parse_target_key("target:user:7").unwrap());
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target,
                        top_message: 8,
                        unread_mention_count: Some(1),
                        ..Default::default()
                    }],
                    messages: vec![p::Message {
                        target,
                        message_id: 8,
                        accept_seq: Some(1),
                        body_revision: Some(1),
                        from_id: 7,
                        ..Default::default()
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            c::GET_CONTACTS | c::GET_SAVED | c::GET_BLOCKED | messagesservice::GET_DIALOGS => {
                vec![]
            }
            usersservice::GET_USERS if self.unread_head => {
                let req = p::GetUsersRequest::decode(bytes).unwrap();
                assert_eq!(req.users.len(), 1);
                assert_eq!(req.users[0].user_id, 7);
                p::GetUsersResponse {
                    users: vec![p::User {
                        user_type: Some(p::user::UserType::Data(p::user::UserData {
                            id: 7,
                            name: Some("Peer".into()),
                            ..Default::default()
                        })),
                    }],
                }
                .encode_to_vec()
            }
            usersservice::GET_USER_COMPLETE
                if self.unread_head
                    && p::GetUserCompleteRequest::decode(bytes).unwrap().user_id == 7 =>
            {
                p::GetUserCompleteResponse {
                    id: 7,
                    name: Some("Peer".into()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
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
            a::GET_PROFILE_PHOTOS if self.gallery.is_some() => {
                assert!(bytes.is_empty());
                self.gallery.as_ref().unwrap().encode_to_vec()
            }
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
            other => panic!("unexpected method {other}"),
        })
    }
}

fn sessions() -> Vec<u8> {
    current_session(SESSION)
}

fn current_session(id: &str) -> Vec<u8> {
    p::GetSessionsResponse {
        sessions: vec![p::Session {
            id: id.into(),
            current: true,
            active_date: 1,
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

struct Reply(oneshot::Sender<Outcome>);

impl Reply {
    fn send(self, bytes: Vec<u8>) -> Result<(), Outcome> {
        self.0.send(Outcome::Payload(bytes))
    }
}

struct Fixture {
    client: Client,
    listener: tokio::net::TcpListener,
    host: syntra_net::tcp::HostHandle,
    plan: Arc<Mutex<Plan>>,
    held: mpsc::Receiver<(RpcRequest, Reply)>,
    sql: rusqlite::Connection,
}

impl Fixture {
    async fn start(path: &str, hold: bool) -> Self {
        let f = Self::open(path, hold, false).await;
        if !hold {
            f.wait(b"cut", 0, Status::CaughtUp).await;
        }
        f
    }

    async fn open(path: &str, hold: bool, hold_poll: bool) -> Self {
        Self::open_until(path, hold, hold_poll, 4102444800).await
    }

    async fn open_until(path: &str, hold: bool, hold_poll: bool, expiry: i64) -> Self {
        Self::authorized(path, hold, hold_poll, expiry, None).await
    }

    async fn authorized(
        path: &str,
        hold: bool,
        hold_poll: bool,
        expiry: i64,
        grant: Option<(bool, Option<String>)>,
    ) -> Self {
        Self::with_plan(
            path,
            expiry,
            grant,
            Plan {
                hold,
                hold_poll,
                ..Default::default()
            },
        )
        .await
    }

    async fn with_plan(
        path: &str,
        expiry: i64,
        grant: Option<(bool, Option<String>)>,
        plan: Plan,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = support::config(listener.local_addr().unwrap());
        let handle = plan.privacy.as_ref().map_or(8, |s| s.handle);
        let mut enrollment = crate::Enrollment::new([9; 32], [handle; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            config,
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(Storage::open(path).unwrap()),
        );
        client.set_principal_user_id(42).await;
        let (store, status): (Arc<dyn crate::SecureEnrollmentStore>, _) =
            if let Some(source) = &plan.privacy {
                source.store(expiry)
            } else {
                let (store, status) =
                    crate::enrollment::review_tests::fixture_store(&client, expiry).await;
                (store, status)
            };
        client.bind_enrollment_store(store.clone()).await.unwrap();
        client
            .retirement
            .bind(support::trust(), &status, store, false, false);
        client.arm_retirement_schedule().await;
        let (tx, held) = mpsc::channel(12);
        let ordinary = plan.ordinary;
        let plan = Arc::new(Mutex::new(plan));
        let server = Self::accept(&listener, plan.clone(), tx);
        let (result, host) = tokio::join!(client.connect(), server);
        result.unwrap();
        // Do not hold the socket's initial request: it serializes InitConnect.
        let startup = client.subscribe_session_state().await.unwrap();
        crate::session_review_tests::review(&startup).await;
        startup.stop();
        assert!(!client.committed_sync_enabled());
        if ordinary {
            assert!(grant.is_none());
            client.start_foreground_sync().await.unwrap();
        } else if let Some((fresh, database)) = grant {
            client
                .start_cloud(Mode::protected_fixture(&client, fresh, database))
                .await
                .unwrap();
        } else {
            client.start_committed_sync().await.unwrap();
        }
        let sql = rusqlite::Connection::open(path).unwrap();
        Self {
            client,
            listener,
            host,
            plan,
            held,
            sql,
        }
    }

    async fn accept(
        listener: &tokio::net::TcpListener,
        shared: Arc<Mutex<Plan>>,
        tx: mpsc::Sender<(RpcRequest, Reply)>,
    ) -> syntra_net::tcp::HostHandle {
        let mut security = support::server_security();
        security.mode = sc::Mode::Returning;
        let handle = shared
            .lock()
            .unwrap()
            .privacy
            .as_ref()
            .map_or(8, |s| s.handle);
        security.store = Some(Arc::new(Keys(handle)));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let answer = shared.lock().unwrap().answer(&r);
            let tx = tx.clone();
            async move {
                let outcome = match answer {
                    Some(bytes) => Outcome::Payload(bytes),
                    None => {
                        let (reply, wait) = oneshot::channel();
                        tx.send((r, Reply(reply))).await.unwrap();
                        wait.await.unwrap_or(Outcome::Payload(vec![]))
                    }
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    }

    async fn send(&self, page: ResultPage, hold: bool, sessions: bool) {
        {
            let mut plan = self.plan.lock().unwrap();
            plan.hold = hold;
            plan.sessions = sessions;
            plan.reads.clear();
            plan.page = Some(page);
        }
        self.client.request_sync(42).await.unwrap();
    }

    fn progress(&self) -> (Vec<u8>, i64, bool) {
        let query =
            "SELECT checkpoint,pending,config FROM recipient_updates_v1 WHERE principal='user:42'";
        self.sql
            .query_row(query, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
    }

    async fn wait(&self, checkpoint: &[u8], pending: i64, status: Status) {
        let done = timeout(WAIT, async {
            loop {
                if self.client.cloud_sync_status().await == status
                    && self.plan.lock().unwrap().page.is_none()
                    && self.progress() == (checkpoint.to_vec(), pending, pending != 0)
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            done.is_ok(),
            "progress {:?}, reads {:?}",
            self.progress(),
            self.plan.lock().unwrap().reads
        );
    }

    fn row(&self) -> (i64, Vec<u8>, Vec<u8>) {
        let query =
            "SELECT revision,service,app_response FROM cloud_config_v1 WHERE principal='user:42'";
        self.sql
            .query_row(query, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
    }

    async fn pair(&mut self) -> (Reply, Reply, Option<u32>) {
        let mut service = None;
        let mut app = None;
        let mut hash = None;
        for _ in 0..2 {
            let (r, reply) = timeout(WAIT, self.held.recv())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "missing pair: {:?} {:?}",
                        self.progress(),
                        self.plan.lock().unwrap().reads
                    )
                })
                .unwrap();
            match r.method.as_str() {
                h::GET_CONFIG => {
                    assert!(r.payload.is_empty());
                    service = Some(reply);
                }
                h::GET_APP_CONFIG => {
                    hash = p::GetAppConfigRequest::decode(&*r.payload).unwrap().hash;
                    app = Some(reply);
                }
                _ => panic!("unexpected held method"),
            }
        }
        (service.unwrap(), app.unwrap(), hash)
    }

    async fn stop(self) {
        self.client.stop().await;
        self.host.close().await;
    }
}

#[tokio::test]
async fn protected_catalog_waits_for_members_and_recovers_without_new_hints() {
    use tinkle_sdk_schema::methods::stickersservice as stickers;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("library");
    let path = path.to_str().unwrap();
    let mut f = Fixture::authorized(path, false, false, 4102444800, Some((true, None))).await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let cold = f.client.local_sticker_library().await.unwrap();
    assert_eq!(cold.installed, Some(vec![]));
    assert_eq!(cold.recent, Some(vec![]));
    // The first poll saw no pack. Only the recipient page introduces it.
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let (poll, release) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(poll.method, LIST_UPDATES);
    {
        let mut plan = f.plan.lock().unwrap();
        plan.installed = true;
        plan.hold_poll = false;
        plan.hold_account = Some(stickers::GET_PACK);
    }
    release
        .send(
            p::ListUpdatesResponse {
                result: Some(batch(vec![Change::InstalledPacksChanged(
                    Default::default(),
                )])),
            }
            .encode_to_vec(),
        )
        .unwrap();
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, stickers::GET_PACK);
    assert_eq!(f.progress(), (b"next".to_vec(), 0, false));
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    let preview = f.client.local_sticker_library().await.unwrap();
    assert!(preview.installed.unwrap()[0].stickers.is_none());
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        held.send(plan.answer(&request).unwrap()).unwrap();
    }
    f.wait(b"next", 0, Status::CaughtUp).await;
    let populated = f.client.local_sticker_library().await.unwrap();
    assert_eq!(
        populated.installed.unwrap()[0]
            .stickers
            .as_ref()
            .unwrap()
            .len(),
        2
    );
    f.plan.lock().unwrap().hold_account = Some(stickers::GET_RECENT_STICKERS);
    let receipt = f
        .client
        .stickers()
        .save_recent_sticker(p::SaveRecentStickerRequest {
            sticker_id: 8,
            unsave: false,
        })
        .await
        .unwrap();
    assert!(receipt.success);
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, stickers::GET_RECENT_STICKERS);
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    assert_eq!(
        f.client.local_sticker_library().await.unwrap().recent,
        Some(vec![])
    );
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        held.send(plan.answer(&request).unwrap()).unwrap();
    }
    f.wait(b"next", 0, Status::CaughtUp).await;
    assert_eq!(
        f.client
            .local_sticker_library()
            .await
            .unwrap()
            .recent
            .unwrap()[0]
            .id,
        8
    );
    f.plan.lock().unwrap().hold_account = Some(stickers::GET_PACK);
    f.send(
        ResultPage::ResetRequired(p::UpdateResetRequired {
            baseline: Some(state(b"reset")),
        }),
        false,
        false,
    )
    .await;
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, stickers::GET_PACK);
    assert_eq!(f.progress(), (b"reset".to_vec(), 1, true));
    let hidden = f.client.local_sticker_library().await.unwrap();
    assert!(hidden.installed.is_none() && hidden.recent.is_none());
    f.stop().await;
    drop(held);
    let f = Fixture::with_plan(
        path,
        4102444800,
        Some((false, None)),
        Plan {
            installed: true,
            recent: true,
            ..Default::default()
        },
    )
    .await;
    // This is a resumed build, not another starting cut or receipt.
    f.wait(b"reset", 0, Status::CaughtUp).await;
    assert_eq!(f.plan.lock().unwrap().cuts, 0);
    let restored = f.client.local_sticker_library().await.unwrap();
    assert_eq!(restored.recent.unwrap()[0].id, 8);
    assert_eq!(
        restored.installed.unwrap()[0]
            .stickers
            .as_ref()
            .unwrap()
            .len(),
        2
    );
    assert!(!f
        .plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .any(|m| m == stickers::SAVE_RECENT_STICKER));
    f.stop().await;
}

#[tokio::test]
async fn protected_deployment_reopens_the_original_build_but_never_adopts_lost_progress() {
    use tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("original");
    let path = path.to_str().unwrap();
    let original = Fixture::authorized(path, true, false, 4102444800, Some((true, None))).await;
    let database = original
        .client
        .sqlite_storage()
        .unwrap()
        .authored_cache_identity()
        .unwrap();
    original.wait(b"cut", 1, Status::Failed).await;
    assert_eq!(original.plan.lock().unwrap().cuts, 1);
    assert!(original.plan.lock().unwrap().polls.is_empty());
    original.stop().await;

    let reopen = Fixture::authorized(
        path,
        false,
        false,
        4102444800,
        Some((false, Some(database.clone()))),
    )
    .await;
    reopen.wait(b"cut", 0, Status::CaughtUp).await;
    assert_eq!(reopen.plan.lock().unwrap().cuts, 0);
    assert!(reopen
        .plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .any(|m| m == GET_DIALOGS));
    assert!(reopen
        .plan
        .lock()
        .unwrap()
        .polls
        .iter()
        .any(|v| v == b"cut"));
    reopen.stop().await;

    let covered = Fixture::authorized(
        path,
        false,
        false,
        4102444800,
        Some((false, Some(database.clone()))),
    )
    .await;
    covered.wait(b"cut", 0, Status::CaughtUp).await;
    assert!(!covered.plan.lock().unwrap().polls.is_empty());
    assert!(!covered
        .plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .any(|m| m == GET_DIALOGS));
    covered.stop().await;

    // Wrong continuity, wrong database, and an empty database asserted to
    // have prior progress all fall back before any recipient method.
    let lost = dir.path().join("lost");
    for (target, fresh, expected) in [
        (path, true, Some(database.clone())),
        (lost.to_str().unwrap(), false, Some(database.clone())),
        (lost.to_str().unwrap(), false, None),
    ] {
        let fallback =
            Fixture::authorized(target, false, false, 4102444800, Some((fresh, expected))).await;
        timeout(WAIT, async {
            loop {
                if fallback.client.cloud_sync_status().await == Status::CaughtUp {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            *fallback.client.foreground_sync.borrow(),
            Mode::Scan
        ));
        {
            let plan = fallback.plan.lock().unwrap();
            assert_eq!(plan.cuts, 0);
            assert!(plan.polls.is_empty() && plan.reads.iter().any(|m| m == GET_DIALOGS));
        }
        if target == path {
            assert_eq!(fallback.progress(), (b"cut".to_vec(), 0, false));
        }
        fallback.stop().await;
    }
}

#[tokio::test]
async fn boost_policy_waiting_on_sqlite_cannot_outlive_its_configuration() {
    use tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION;
    // A concurrent display commit may refuse delivery. Check the durable
    // value on every attempt, not just after the competing writer is done.
    async fn withdrawn(f: &Fixture) {
        let generation = f.client.session_generation().unwrap();
        let db = f.client.sqlite_storage().unwrap();
        let proof = f.row();
        timeout(PAGE_TIME, async {
            loop {
                assert_eq!(f.row(), proof);
                assert!(f.client.session_state.active_on(&generation));
                assert_eq!(
                    db.local_boost_allowance("user:42", &f.client.cloud_namespace)
                        .unwrap(),
                    None
                );
                match f.client.local_boost_policy().await {
                    Err(TinkleError::Sync(reason)) if reason == "read scope changed" => {
                        tokio::task::yield_now().await;
                    }
                    value => {
                        assert_eq!(value.unwrap().extra_shared_pins, None);
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let g = f.client.session_generation().unwrap();
    let db = f.client.sqlite_storage().unwrap();
    let source = f.client.cloud_namespace.clone();
    let committed = async || {
        timeout(WAIT, async {
            while db.local_boost_allowance("user:42", &source).unwrap() != Some(2) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    committed().await;
    f.plan.lock().unwrap().hold_account = Some(GET_BOOST_CONFIGURATION);
    g.cloud.hint();
    let (request, policy) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, GET_BOOST_CONFIGURATION);
    assert!(f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    withdrawn(&f).await;
    f.sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    policy
        .send(
            p::GetBoostConfigurationResponse {
                extra_shared_pins: 5,
            }
            .encode_to_vec(),
        )
        .unwrap();
    timeout(PAGE_TIME, async {
        while f.client.checkpoint_save.try_lock().is_ok()
            || db
                .try_capture_live_message_scope("user:42")
                .unwrap()
                .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    f.plan.lock().unwrap().hold = true;
    g.cloud.hint();
    f.sql.execute_batch("ROLLBACK").unwrap();
    // No successor commit has run, so it cannot mask a late write.
    let (service_reply, app_reply, _) = f.pair().await;
    withdrawn(&f).await;
    f.plan.lock().unwrap().hold_account = None;
    service_reply.send(service(300)).unwrap();
    app_reply.send(app()).unwrap();
    committed().await;
    f.stop().await;
}

#[tokio::test]
async fn configuration_changed_requires_current_pair_after_newer_hint_and_bad_validator() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let old = f.row();
    let mut commits = f.client.session_generation().unwrap().cloud.commits();
    let hint = Change::ConfigurationChanged(p::ConfigurationChanged {});
    f.send(batch(vec![hint.clone(), hint]), true, false).await;
    let (s, a, hash) = f.pair().await;
    assert_eq!(hash, Some(0));
    s.send(service(301)).unwrap();
    f.wait(b"next", 2, Status::Failed).await;
    assert_eq!(f.row(), old);
    assert!(!commits.has_changed().unwrap());
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    let mut hints = f.client.session_generation().unwrap().cloud.hints();
    f.host
        .host
        .notify(
            prost_types::Any {
                type_url: "type.googleapis.com/tinkle.v1.ConfigurationChanged".into(),
                value: vec![],
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
    timeout(PAGE_TIME, hints.changed()).await.unwrap().unwrap();
    a.send(app()).unwrap();
    let (s, a, _) = f.pair().await;
    assert_eq!(f.row(), old);
    assert!(!commits.has_changed().unwrap());
    a.send(
        p::GetAppConfigResponse {
            hash: 77,
            config: None,
        }
        .encode_to_vec(),
    )
    .unwrap();
    s.send(service(302)).unwrap();
    let (s, a, hash) = f.pair().await;
    assert_eq!(hash, None);
    assert_eq!(f.row(), old);
    assert!(!commits.has_changed().unwrap());
    assert_eq!(f.progress(), (b"next".to_vec(), 2, true));
    a.send(app()).unwrap();
    s.send(service(303)).unwrap();
    timeout(PAGE_TIME, commits.changed())
        .await
        .unwrap()
        .unwrap();
    let committed = commits.borrow_and_update().as_ref().unwrap().1.revision();
    assert_eq!(f.row().0, committed);
    f.wait(b"next", 0, Status::CaughtUp).await;
    let (revision, body, response) = f.row();
    assert_eq!(revision, committed);
    assert_ne!(revision, old.0);
    assert_eq!((body, response), (service(303), app()));
    assert!(f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    assert!(f.client.cloud_config(43).await.is_err());
    f.stop().await;
}

#[tokio::test]
async fn expired_service_reply_cannot_borrow_time_from_the_app_reply() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let old = f.row();
    let commits = f.client.session_generation().unwrap().cloud.commits();
    f.send(
        batch(vec![Change::ConfigurationChanged(Default::default())]),
        true,
        false,
    )
    .await;
    let (s, a, _) = f.pair().await;
    s.send(service(1)).unwrap();
    timeout(PAGE_TIME, async {
        while f.client.pending_len().await != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(1150)).await;
    a.send(app()).unwrap();
    let (s, a, _) = f.pair().await;
    assert_eq!(f.row(), old);
    assert!(!commits.has_changed().unwrap());
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    s.send(service(413)).unwrap();
    a.send(app()).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    f.stop().await;
}

#[tokio::test]
async fn enrollment_expiry_during_a_pair_prevents_commit_and_completion() {
    let dir = tempfile::tempdir().unwrap();
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
    };
    // The initial build can take the supervisor's five-second retry turn.
    let expiry = now().as_secs() + 12;
    let mut f = Fixture::open_until(
        dir.path().join("cache").to_str().unwrap(),
        false,
        false,
        expiry as i64,
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let old = f.row();
    let generation = f.client.session_generation().unwrap();
    let commits = generation.cloud.commits();
    f.send(
        batch(vec![Change::ConfigurationChanged(Default::default())]),
        true,
        false,
    )
    .await;
    let (s, a, _) = f.pair().await;
    assert!(f.client.config_owner_current());
    s.send(service(414)).unwrap();
    sleep(Duration::from_secs(expiry).saturating_sub(now()) + Duration::from_millis(10)).await;
    assert!(!f.client.config_owner_current());
    a.send(app()).unwrap();
    timeout(PAGE_TIME, async {
        while f.client.pending_len().await != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    f.wait(b"next", 2, Status::Unknown).await;
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    f.client.stop().await;
    assert_eq!(f.row(), old);
    assert!(!commits.has_changed().unwrap());
    f.host.close().await;
}

#[tokio::test]
async fn failed_pair_commit_cannot_notify_or_replace_the_last_known_config() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let mut commits = f.client.session_generation().unwrap().cloud.commits();
    let old = f.row();
    f.sql
        .execute_batch(
            "CREATE TRIGGER fail_pair BEFORE INSERT ON cloud_config_v1
        BEGIN SELECT RAISE(ABORT,'interrupted'); END;",
        )
        .unwrap();
    f.send(
        batch(vec![Change::ConfigurationChanged(Default::default())]),
        true,
        false,
    )
    .await;
    let (s, a, _) = f.pair().await;
    s.send(service(420)).unwrap();
    a.send(app()).unwrap();
    let (s, a, _) = f.pair().await;
    assert!(!commits.has_changed().unwrap());
    assert_eq!(f.row(), old);
    assert_eq!(f.progress(), (b"next".to_vec(), 2, true));
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    f.sql.execute_batch("DROP TRIGGER fail_pair").unwrap();
    s.send(service(421)).unwrap();
    a.send(app()).unwrap();
    timeout(PAGE_TIME, commits.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.row().1, service(421));
    f.wait(b"next", 0, Status::CaughtUp).await;
    f.stop().await;
}

#[tokio::test]
async fn superseding_broad_page_cannot_reuse_a_held_pair() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let hint = Change::ReconciliationRequired(Default::default());
    let old = f.row();
    let mut commits = f.client.session_generation().unwrap().cloud.commits();
    f.send(batch(vec![hint.clone(), hint.clone()]), true, false)
        .await;
    let (first_service, first_app, _) = f.pair().await;
    f.wait(b"next", 2, Status::Failed).await;
    let ResultPage::Complete(mut later) = batch(vec![hint]) else {
        unreachable!()
    };
    later.next_state = Some(state(b"newer"));
    // Drive the in-progress target turn before the supervisor's retry timer.
    // The older Help pair remains in flight on the same connection.
    let reader = f.client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: "user:42".into(),
        incarnation: f
            .client
            .sqlite_storage()
            .unwrap()
            .principal_cache_incarnation("user:42")
            .unwrap(),
        id: f
            .sql
            .query_row(
                "SELECT pass FROM cloud_scan WHERE principal='user:42'",
                [],
                |r| r.get(0),
            )
            .unwrap(),
    };
    f.plan.lock().unwrap().page = Some(ResultPage::Complete(later));
    assert!(matches!(
        reader.update_step(&pass, false).await,
        Ok(Step::Rescan)
    ));
    assert_eq!(f.progress(), (b"newer".to_vec(), 2, true));
    first_service.send(service(411)).unwrap();
    first_app.send(app()).unwrap();
    let (s, a, _) = f.pair().await;
    assert!(!commits.has_changed().unwrap());
    assert_eq!(f.row(), old);
    let flags: bool = f.sql.query_row(
        "SELECT sessions AND config AND actions FROM recipient_updates_v1 WHERE principal='user:42'",
        [], |r| r.get(0),
    ).unwrap();
    assert!(flags);
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    s.send(service(412)).unwrap();
    a.send(app()).unwrap();
    timeout(PAGE_TIME, commits.changed())
        .await
        .unwrap()
        .unwrap();
    f.wait(b"newer", 0, Status::CaughtUp).await;
    assert_eq!(f.row().1, service(412));
    f.stop().await;
}

#[tokio::test]
async fn reconciliation_required_waits_for_sessions_and_pair_across_reopen_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let mut f = Fixture::start(path, false).await;
    let hint = Change::ReconciliationRequired(p::ReconciliationRequired {});
    f.send(batch(vec![hint]), false, true).await;
    let (r, review) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(r.method, a::GET_SESSIONS);
    f.wait(b"next", 2, Status::Failed).await;
    let query = "SELECT sessions AND actions FROM recipient_updates_v1";
    assert!(f.sql.query_row(query, [], |r| r.get::<_, bool>(0)).unwrap());
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    drop(review);
    f.stop().await;
    let mut f = Fixture::start(path, true).await;
    let (s, a, _) = f.pair().await;
    f.wait(b"next", 2, Status::Failed).await;
    assert_eq!(f.plan.lock().unwrap().cuts, 0);
    f.plan.lock().unwrap().hold = false;
    s.send(service(304)).unwrap();
    a.send(app()).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    let summary = f
        .client
        .account()
        .local_session_summaries(42)
        .await
        .unwrap();
    assert!(summary.unwrap().fresh);
    f.send(
        ResultPage::ResetRequired(p::UpdateResetRequired {
            baseline: Some(state(b"reset")),
        }),
        true,
        false,
    )
    .await;
    let (s, a, hash) = f.pair().await;
    assert_eq!(hash, Some(0));
    a.send(vec![]).unwrap();
    f.wait(b"reset", 1, Status::Failed).await;
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    s.send(service(305)).unwrap();
    f.wait(b"reset", 0, Status::CaughtUp).await;
    assert_eq!(f.row().1, service(305));
    assert_eq!(f.row().2, app());
    f.stop().await;
}

#[tokio::test]
async fn complete_batch_must_advance_even_when_its_only_effect_is_read_demand() {
    let dir = tempfile::tempdir().unwrap();
    for hint in [
        Change::ConfigurationChanged(Default::default()),
        Change::ReconciliationRequired(Default::default()),
    ] {
        let path = dir.path().join("cache");
        let f = Fixture::start(path.to_str().unwrap(), false).await;
        let before = f.row();
        let ResultPage::Complete(mut repeated) = batch(vec![hint]) else {
            unreachable!()
        };
        repeated.next_state = Some(state(b"cut"));
        f.send(ResultPage::Complete(repeated), true, true).await;
        f.wait(b"cut", 0, Status::Failed).await;
        assert!(f.held.is_empty());
        assert_eq!(f.row(), before);
        f.send(ResultPage::CaughtUp(state(b"cut")), false, false)
            .await;
        f.wait(b"cut", 0, Status::CaughtUp).await;
        f.stop().await;
    }
}

#[tokio::test]
async fn workforce_user_info_changed_blocks_mixed_page_without_delivery_or_progress() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let old = f.row();
    let restricted = Change::WorkforceUserInfoChanged(p::WorkforceUserInfoChanged { user_id: 77 });
    let hint = Change::ConfigurationChanged(Default::default());
    f.send(batch(vec![hint, restricted]), true, false).await;
    f.wait(b"cut", 0, Status::Failed).await;
    assert!(f.held.is_empty());
    assert_eq!(f.row(), old);
    assert_eq!(f.plan.lock().unwrap().cuts, 1);
    assert!(f.plan.lock().unwrap().polls.iter().all(|p| p == b"cut"));
    let reads = f.plan.lock().unwrap().reads.clone();
    assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")));
    f.stop().await;
}

#[tokio::test]
async fn protected_cut_cannot_poll_while_either_help_reply_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::start(dir.path().join("cache").to_str().unwrap(), true).await;
    let (s, a, hash) = f.pair().await;
    assert_eq!(hash, None);
    f.wait(b"cut", 1, Status::Failed).await;
    assert!(f.plan.lock().unwrap().polls.is_empty());
    assert!(f.client.cloud_config(42).await.unwrap().is_none());
    // This pair may have started before the cut. It must not be credited even
    // when the peer returns a plausible app body with the invalid service TTL.
    a.send(app()).unwrap();
    s.send(service(0)).unwrap();
    let (s, a, hash) = f.pair().await;
    assert_eq!(hash, None);
    assert_eq!(f.progress(), (b"cut".to_vec(), 1, true));
    assert!(f.plan.lock().unwrap().polls.is_empty());
    s.send(service(307)).unwrap();
    a.send(app()).unwrap();
    f.wait(b"cut", 0, Status::CaughtUp).await;
    assert_eq!(f.row().1, service(307));
    f.stop().await;
}

#[tokio::test]
async fn reconciliation_required_cannot_acknowledge_an_unresolved_action() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::start(dir.path().join("cache").to_str().unwrap(), false).await;
    let before = f.row().0;
    f.sql
        .execute(
            "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
             VALUES('user:42',?,'pending','target:user:7','pending',X'01',14)",
            [&f.client.cloud_namespace],
        )
        .unwrap();
    let hint = Change::ReconciliationRequired(p::ReconciliationRequired {});
    f.send(batch(vec![hint]), false, false).await;
    f.wait(b"next", 2, Status::Failed).await;
    timeout(WAIT, async {
        while f.row().0 == before || !f.client.cloud_config(42).await.unwrap().unwrap().fresh {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let query = "SELECT state FROM outgoing_jobs WHERE job_id='pending'";
    assert_eq!(
        f.sql.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
        14
    );
    // Observe another pass; a request must not manufacture another config hint.
    let generation = f.client.session_generation().unwrap();
    let retry = generation.cloud.hints();
    let config = f.row();
    let polls = f.plan.lock().unwrap().polls.len();
    let pass = || {
        f.sql
            .query_row("SELECT pass FROM cloud_scan", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let original = pass();
    f.client.request_sync(42).await.unwrap();
    timeout(WAIT, async {
        while pass() == original {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    f.wait(b"next", 2, Status::Failed).await;
    assert!(!retry.has_changed().unwrap());
    assert_eq!(f.row(), config);
    assert_eq!(f.plan.lock().unwrap().polls.len(), polls);
    assert_eq!(f.progress(), (b"next".to_vec(), 2, true));
    f.stop().await;
}

// Each denial retires authority. Never set authentication on the old socket
// to finish the other half of the pair.
async fn denied_pair(change: Change, denied: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let broad = matches!(change, Change::ReconciliationRequired(_));
    let mut f = Fixture::start(path, false).await;
    let old = f.row();
    let generation = f.client.session_generation().unwrap();
    let commits = generation.cloud.commits();
    f.send(batch(vec![change]), true, false).await;
    let (service_reply, app_reply, hash) = f.pair().await;
    assert_eq!(hash, Some(0));
    f.wait(b"next", 2, Status::Failed).await;
    let status = f.client.subscribe_sync_status(42).await.unwrap();
    assert_eq!(status.next().await.unwrap(), Some(Status::Failed));
    let (refused, late, bytes) = match denied {
        h::GET_CONFIG => (service_reply, app_reply, app()),
        h::GET_APP_CONFIG => (app_reply, service_reply, service(401)),
        _ => unreachable!(),
    };
    own_dialog_tests::deny(refused.0);
    timeout(PAGE_TIME, async {
        while !f.client.session_state.denied() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Cancellation may already have dropped the peer handler.
    let _ = late.send(bytes);
    assert_eq!(
        timeout(PAGE_TIME, status.next()).await.unwrap().unwrap(),
        None
    );
    assert!(f.client.request_sync(42).await.is_err());
    assert!(f.client.subscribe_sync_status(42).await.is_err());
    assert_eq!(f.client.cloud_sync_status().await, Status::Unknown);
    assert_eq!(
        f.client.session_status().await.authorization,
        crate::SessionAuthorization::Unknown
    );
    assert!(!f.client.session_state.active_on(&generation));
    assert!(generation.cloud.confirmation().is_none());
    assert!(!commits.has_changed().unwrap());
    assert!(!f.client.cloud_config(42).await.unwrap().unwrap().fresh);
    assert!(f.client.cloud_config(43).await.is_err());
    assert_eq!(f.row(), old);
    assert_eq!(f.progress(), (b"next".to_vec(), 2, true));
    drop(status);
    f.stop().await;

    let mut resumed = Fixture::start(path, true).await;
    let (s, a, _) = resumed.pair().await;
    resumed.wait(b"next", 2, Status::Failed).await;
    assert_eq!(resumed.row(), old);
    let query = "SELECT sessions,actions FROM recipient_updates_v1 WHERE principal='user:42'";
    let flags: (bool, bool) = resumed
        .sql
        .query_row(query, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(flags, (broad, broad));
    assert_eq!(resumed.plan.lock().unwrap().cuts, 0);
    assert!(!resumed.client.session_state.active_on(&generation));
    // A startup read can precede the supervisor's reissued demand.
    resumed.plan.lock().unwrap().hold = false;
    s.send(service(302)).unwrap();
    a.send(app()).unwrap();
    resumed.wait(b"next", 0, Status::CaughtUp).await;
    assert_ne!(resumed.row().0, old.0);
    let summary = resumed.client.cloud_config(42).await.unwrap().unwrap();
    assert!(summary.fresh);
    resumed.stop().await;
}

#[tokio::test]
async fn configuration_changed_denial_of_either_reader_preserves_pending_pair() {
    for method in [h::GET_CONFIG, h::GET_APP_CONFIG] {
        let hint = Change::ConfigurationChanged(p::ConfigurationChanged {});
        denied_pair(hint, method).await;
    }
}

#[tokio::test]
async fn reconciliation_required_denial_of_either_reader_preserves_all_demands() {
    for method in [h::GET_CONFIG, h::GET_APP_CONFIG] {
        let hint = Change::ReconciliationRequired(p::ReconciliationRequired {});
        denied_pair(hint, method).await;
    }
}

#[tokio::test]
async fn workforce_refusal_survives_held_poll_stop_and_replay_without_reauthorization() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let mut f = Fixture::start(path, false).await;
    let db = f.client.sqlite_storage().unwrap();
    let target = "target:room:7";
    db.save_journal("user:42", target, 31).unwrap();
    let page = batch(vec![
        Change::WorkforceUserInfoChanged(p::WorkforceUserInfoChanged { user_id: 77 }),
        Change::ConversationAccessChanged(p::ConversationAccessChanged {
            target: Some(parse_target_key(target).unwrap()),
        }),
        Change::ReconciliationRequired(p::ReconciliationRequired {}),
    ]);
    let wire = p::ListUpdatesResponse { result: Some(page) }.encode_to_vec();
    f.plan.lock().unwrap().hold_poll = true;
    f.client.request_sync(42).await.unwrap();
    let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(r.method, LIST_UPDATES);
    assert!(!held.0.is_closed());
    let old = f.row();
    let status = f.client.subscribe_sync_status(42).await.unwrap();
    assert_ne!(status.next().await.unwrap(), Some(Status::CaughtUp));
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    timeout(WAIT, f.client.stop()).await.unwrap();
    let _ = held.send(wire.clone());
    assert_eq!(status.next().await.unwrap(), None);
    assert_eq!(f.row(), old);
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    assert!(db.stream_state("user:42", target).unwrap().valid);
    f.host.close().await;
    drop((db, status, f.client, f.sql));

    // Reopen and replay twice. The independent withdrawal survives refusal;
    // neither the administrative subject nor a broad hint grants room access.
    for replay in 0..2 {
        let mut f = Fixture::open(path, false, true).await;
        let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(r.method, LIST_UPDATES);
        let req = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
        assert_eq!(&*req.after_checkpoint, b"cut");
        assert_eq!(f.plan.lock().unwrap().cuts, 0);
        let db = f.client.sqlite_storage().unwrap();
        assert_eq!(
            db.stream_state("user:42", target).unwrap().valid,
            replay == 0
        );
        let hints = f.client.session_generation().unwrap().cloud.hints();
        held.send(wire.clone()).unwrap();
        f.wait(b"cut", 0, Status::Failed).await;
        assert!(!hints.has_changed().unwrap());
        assert!(!db.stream_state("user:42", target).unwrap().valid);
        assert_eq!(db.load_journal("user:42", target).unwrap(), Some(31));
        assert!(db.cached_message_ids("user:42", target).unwrap().is_empty());
        assert!(db.save_journal("user:42", target, 32).is_err());
        let reads = f.plan.lock().unwrap().reads.clone();
        assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")));
        assert!(!reads.iter().any(|m| m.ends_with("/GetHistory")));
        drop(db);
        f.stop().await;
    }

    // A subsequent valid account-wide repair still has no target-specific grant.
    let mut f = Fixture::open(path, false, true).await;
    let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(r.method, LIST_UPDATES);
    let req = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
    assert_eq!(&*req.after_checkpoint, b"cut");
    let hint = Change::ReconciliationRequired(p::ReconciliationRequired {});
    let response = p::ListUpdatesResponse {
        result: Some(batch(vec![hint])),
    };
    held.send(response.encode_to_vec()).unwrap();
    f.wait(b"next", 0, Status::CaughtUp).await;
    let db = f.client.sqlite_storage().unwrap();
    assert!(!db.stream_state("user:42", target).unwrap().valid);
    assert_eq!(db.load_journal("user:42", target).unwrap(), Some(31));
    assert!(db.save_journal("user:42", target, 32).is_err());
    let reads = f.plan.lock().unwrap().reads.clone();
    assert!(!reads.iter().any(|m| m.ends_with("/GetHistory")));
    assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")));
    f.stop().await;
}
