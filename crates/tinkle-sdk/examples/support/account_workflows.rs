//! Opt-in account acceptance, using the existing enrollment authority and pinned wire types.
//! Control contract: create {mobile_acceptance:true,account_workflows:true}.
//! All account_workflows_* controls require id. hold/release take lane=profile|directory;
//! boost_room enables a managed group with two contributors.
//! display steps are opt-in barriers for the linked Swift observation host only.
//! snapshot takes revision=1|2 and withheld=bool; hint takes
//! kind=owner|peer|contacts|preferences|all (peer: user_id).
//! replace selects a fresh same-owner authority, never an ACTIVE credential. Restart
//! clients with expect_restore; fixture state survives clients, not fixture process death.
//! offline/online refuse/reopen the same TCP port (online returns draining until joins
//! settle). requests.account_workflows records handler attempts/results, not delivery acknowledgments.
//! Trace v1 retains attempt objects (consume their method fields, not whole-object equality).
//! Peers 1001..=1205 are discovered through Contacts; GetSaved defaults to Unavailable.
//! {"op":"account_workflows_saved_ready","id":N} irreversibly enables an authoritative empty
//! GetSaved response for subsequent requests; repeats are idempotent. It neither sends a
//! notification nor writes client coverage. Snapshot fields saved_ready, saved_attempts
//! (all decrypted GetSaved handler attempts), and saved_ready_transitions (0 or 1) expose it.
//! revoke_policy takes denied=bool for linked-session refusal; current-session revocation
//! is outside this fixture. Successful Logout invalidates the actual authority before selecting
//! the second authority for one genuine same-owner re-enrollment.
use super::mobile_acceptance::Authority;
use prost::Message as Wire;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, Weak,
    },
};
use syntra_core::{secure_channel::Mode, ErrorCode};
use syntra_runtime::{connection::CancelToken, HandlerOutcome, Host};
use tinkle_sdk_schema::{
    methods::{
        accountservice as a, authservice, botsservice as bots, channelsservice as channels,
        connectionservice as conn, contactsservice as c, helpservice as h, messagesservice as m,
        socialservice as social, stickersservice as stickers, usersservice as u,
    },
    proto::*,
};
use tokio_util::sync::CancellationToken;

#[path = "account_workflows/analytics.rs"]
mod analytics;
#[path = "account_workflows/checkout.rs"]
mod checkout;
#[path = "account_workflows/community.rs"]
mod community;
#[path = "account_workflows/direct.rs"]
mod direct;
#[path = "account_workflows/group_calls.rs"]
mod group_calls;

const OWNER: i64 = 42;
pub(super) const PEER_COUNT: i64 = 205;
const FIRST_PEER: i64 = 1001;
pub(super) const LAST_PEER: i64 = FIRST_PEER + PEER_COUNT - 1;
const CURRENT: &str = "22222222-2222-4222-8222-222222222222";
const REPLACEMENT: &str = "88888888-8888-4888-8888-888888888888";
const REVIEW: &str = "77777777-7777-4777-8777-777777777777";
const CONFIRMED: &str = "99999999-9999-4999-8999-999999999999";
const MAX_ATTEMPTS: usize = 4096;

pub fn valid_create(request: &Value) -> bool {
    request["account_workflows"] == true
        && request["mobile_acceptance"] == true
        && fields(request, &["op", "account_workflows", "mobile_acceptance"])
}
pub fn simple_control(request: &Value) -> bool {
    fields(request, &["op", "id"])
}
pub fn valid_control(request: &Value) -> bool {
    match request["op"].as_str() {
        Some("requests" | "expect_restore" | "close") => simple_control(request),
        Some(op) => op.starts_with("account_workflows_"),
        None => false,
    }
}
fn fields(request: &Value, allowed: &[&str]) -> bool {
    request
        .as_object()
        .is_some_and(|m| m.keys().all(|k| allowed.contains(&k.as_str())))
}
fn error() -> HandlerOutcome {
    HandlerOutcome::error(
        ErrorCode::InvalidArgument,
        "invalid account workflows request",
    )
}
fn payload(value: impl Wire) -> HandlerOutcome {
    HandlerOutcome::Payload(value.encode_to_vec())
}
fn label(method: &str) -> &'static str {
    tinkle_sdk_schema::methods::ALL_METHODS
        .iter()
        .find(|e| e.0 == method)
        .map_or("unknown", |e| e.0)
}

pub struct Fixture {
    first: Authority,
    second: Authority,
    state: Mutex<State>,
    channel_transition: tokio::sync::Mutex<()>,
}
struct State {
    post_attempt: Option<Vec<u8>>,
    checkout: Option<checkout::Store>,
    direct: direct::Peer,
    display: Display,
    sticker_favorite: bool,
    boost_room: bool,
    boost_request: Option<Vec<u8>>,
    community: community::Observations,
    room_calls: group_calls::Observations,
    replacement: bool,
    revision: u8,
    withheld: bool,
    reviewed: bool,
    revoked: BTreeSet<String>,
    deny_revocation: bool,
    revocation_attempts: u64,
    revocation_mutations: u64,
    saved_ready: bool,
    saved_attempts: u64,
    saved_ready_transitions: u8,
    profile: Option<CancellationToken>,
    directory: Option<CancellationToken>,
    total: u64,
    attempts: Vec<Value>,
}

#[derive(Default)]
enum Display {
    #[default]
    Off,
    Populated,
    CallsRemoved,
    DailyHeld(CancellationToken),
    Empty,
    ArmExpiry,
    Covered(i64, CancellationToken),
    HistoryUnavailable,
}

impl Default for Fixture {
    fn default() -> Self {
        Self {
            first: Authority::default(),
            second: Authority::second_device(),
            channel_transition: tokio::sync::Mutex::new(()),
            state: Mutex::new(State {
                post_attempt: None,
                checkout: None,
                direct: Default::default(),
                display: Display::Off,
                sticker_favorite: false,
                boost_room: false,
                boost_request: None,
                community: community::Observations::default(),
                room_calls: Default::default(),
                replacement: false,
                revision: 1,
                withheld: false,
                reviewed: false,
                revoked: BTreeSet::new(),
                deny_revocation: false,
                revocation_attempts: 0,
                revocation_mutations: 0,
                saved_ready: false,
                saved_attempts: 0,
                saved_ready_transitions: 0,
                profile: None,
                directory: None,
                total: 0,
                attempts: vec![],
            }),
        }
    }
}

// Drop records cancellation/teardown even if the runtime drops a held handler future.
struct Attempt<'a> {
    fixture: &'a Fixture,
    index: Option<usize>,
}
impl Attempt<'_> {
    fn status(&self, status: &str) {
        if let Some(index) = self.index {
            self.fixture.state.lock().unwrap().attempts[index]["status"] = json!(status);
        }
    }
    fn finish(mut self, outcome: &HandlerOutcome) {
        self.status(if matches!(outcome, HandlerOutcome::Payload(_)) {
            "payload"
        } else {
            "error"
        });
        self.index = None;
    }
}
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.status("cancelled");
    }
}

impl Fixture {
    pub fn authority(&self) -> Authority {
        if self.state.lock().unwrap().replacement {
            self.second.clone()
        } else {
            self.first.clone()
        }
    }
    pub fn snapshot(&self) -> Value {
        let s = self.state.lock().unwrap();
        json!({"version":1,"peer_count":PEER_COUNT,"attempts":s.attempts,"total":s.total,"overflow":s.total > MAX_ATTEMPTS as u64,
            "revision":s.revision,"withheld":s.withheld,"replacement":s.replacement,
            "revocation_attempts":s.revocation_attempts,"revocation_mutations":s.revocation_mutations,
            "revocation_denied":s.deny_revocation,
            "saved_ready":s.saved_ready,"saved_attempts":s.saved_attempts,"saved_ready_transitions":s.saved_ready_transitions,
            "profile_held":s.profile.is_some(),"directory_held":s.directory.is_some()})
    }
    fn attempt(
        &self,
        mode: Mode,
        socket: u64,
        method: &str,
        nested: bool,
        bytes: &[u8],
    ) -> Attempt<'_> {
        let mut s = self.state.lock().unwrap();
        s.total += 1;
        if method == a::REVOKE_SESSION {
            s.revocation_attempts += 1;
        }
        if method == c::GET_SAVED {
            s.saved_attempts += 1;
        }
        let index = (s.attempts.len() < MAX_ATTEMPTS).then(|| {
            let mut event = json!({"sequence":s.total,"socket":socket,"method":label(method),
                "nested":nested,"returning":mode == Mode::Returning,"status":"attempted"});
            if method == u::GET_USERS {
                event["batch"] = GetUsersRequest::decode(bytes)
                    .ok()
                    .map(|r| json!(r.users.len()))
                    .unwrap_or(Value::Null);
            }
            if method == u::GET_USER_COMPLETE {
                event["subject"] = json!(match GetUserCompleteRequest::decode(bytes)
                    .ok()
                    .map(|r| r.user_id)
                {
                    Some(OWNER) => "owner",
                    Some(id) if (FIRST_PEER..=LAST_PEER).contains(&id) => "peer",
                    _ => "unknown",
                });
            }
            let index = s.attempts.len();
            s.attempts.push(event);
            index
        });
        Attempt {
            fixture: self,
            index,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch(
        &self,
        authority: &Authority,
        mode: Mode,
        socket: u64,
        initialized: &AtomicBool,
        method: &str,
        bytes: &[u8],
        cancel: CancelToken,
    ) -> HandlerOutcome {
        let outer = self.attempt(mode, socket, method, false, bytes);
        let wrapped = method == conn::INIT_CONNECT;
        let outcome = if wrapped {
            match InitConnectRequest::decode(bytes) {
                Ok(r) => {
                    // Count nested attempts even when the enclosing client labels are invalid.
                    let nested = self.attempt(mode, socket, &r.method, true, &r.payload);
                    let result = if r.client.as_ref().is_some_and(|i| {
                        [
                            &i.device_model,
                            &i.platform,
                            &i.os_version,
                            &i.app_version,
                            &i.app_build,
                        ]
                        .iter()
                        .all(|v| !v.trim().is_empty())
                    }) {
                        initialized.store(true, Ordering::SeqCst);
                        self.reply(authority, mode, &r.method, &r.payload, &nested, cancel)
                            .await
                    } else {
                        error()
                    };
                    nested.finish(&result);
                    match result {
                        HandlerOutcome::Payload(bytes) => payload(InitConnectResponse {
                            payload: bytes.into(),
                        }),
                        other => other,
                    }
                }
                Err(_) => error(),
            }
        } else if initialized.load(Ordering::SeqCst) {
            self.reply(authority, mode, method, bytes, &outer, cancel)
                .await
        } else {
            HandlerOutcome::error(ErrorCode::FailedPrecondition, "initialize first")
        };
        outer.finish(&outcome);
        outcome
    }

    async fn reply(
        &self,
        authority: &Authority,
        mode: Mode,
        method: &str,
        bytes: &[u8],
        attempt: &Attempt<'_>,
        cancel: CancelToken,
    ) -> HandlerOutcome {
        // Enrollment and status remain exclusively owned by the original true authority.
        if matches!(
            method,
            authservice::SEND_CODE
                | authservice::SIGN_IN
                | authservice::RESUME_ENROLLMENT
                | authservice::ACTIVATE_ENROLLMENT
                | authservice::GET_ENROLLMENT_DISPOSITION
        ) {
            return authority.reply(mode, method, bytes);
        }
        if mode != Mode::Returning || !authority.active() {
            return HandlerOutcome::error(
                ErrorCode::PermissionDenied,
                "active fixture enrollment required",
            );
        }
        let current = if matches!(
            method,
            a::GET_SESSIONS | a::CONFIRM_SESSION | a::REVOKE_SESSION | a::LOGOUT
        ) {
            let HandlerOutcome::Payload(bytes) = authority.reply(mode, a::GET_SESSIONS, &[]) else {
                return error();
            };
            let Ok(response) = GetSessionsResponse::decode(bytes.as_slice()) else {
                return error();
            };
            let Some(session) = response.sessions.into_iter().find(|s| s.current) else {
                return error();
            };
            session.id
        } else {
            String::new()
        };
        if method == a::LOGOUT {
            if LogoutRequest::decode(bytes).is_err() {
                return error();
            }
            let result = authority.reply(mode, method, bytes);
            if current == CURRENT
                && matches!(&result, HandlerOutcome::Payload(body) if LogoutResponse::decode(body.as_slice()).is_ok_and(|r|r.logged_out))
            {
                self.state.lock().unwrap().replacement = true;
            }
            return result;
        }
        let (result, gate) = {
            // A read prompted by a channel notification must see its committed visibility.
            let _channel_transition = if method.starts_with("/tinkle.v1.ChannelsService/") {
                Some(self.channel_transition.lock().await)
            } else {
                None
            };
            let mut s = self.state.lock().unwrap();
            let lane = match method {
                u::GET_USER_COMPLETE => Some("profile"),
                // Saved readiness is separate from directory holds, including scheduled Retry.
                u::GET_USERS | c::GET_CONTACTS | c::GET_BLOCKED => Some("directory"),
                _ => None,
            };
            let gate = match lane {
                Some("profile") => s.profile.clone(),
                Some("directory") => s.directory.clone(),
                _ if method == social::LIST_DAILY_FEED => match &s.display {
                    Display::DailyHeld(gate) => Some(gate.clone()),
                    _ => None,
                },
                _ if method == tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS => {
                    match &s.display {
                        Display::Covered(_, gate) => Some(gate.clone()),
                        _ => None,
                    }
                }
                _ => None,
            };
            // Freeze response before holding it: changing the fixture must not rewrite an in-flight result.
            let result = read(&mut s, &current, method, bytes).unwrap_or_else(error);
            (result, gate)
        };
        if let Some(gate) = gate {
            attempt.status("held");
            tokio::select! { biased;
                _ = cancel.cancelled() => return HandlerOutcome::error(ErrorCode::Cancelled, "fixture wait cancelled"),
                _ = gate.cancelled() => (),
            }
        }
        result
    }

    pub async fn control(&self, r: &Value, hosts: &Mutex<Vec<Weak<Host>>>) -> Value {
        let denied = || json!({"error":"invalid account workflows control"});
        let op = r["op"].as_str().unwrap_or("");
        match op {
            "account_workflows_display" if fields(r, &["op", "id", "step"]) => {
                use tinkle_sdk_schema::sync::{CALL_UPDATE_URL, DIALOG_UPDATE_URL};
                use update::Change;
                let channel_visibility = match r["step"].as_str() {
                    Some("channel") => Some(true),
                    Some("remove-channel") => Some(false),
                    _ => None,
                };
                let _channel_transition = if channel_visibility.is_some() {
                    Some(self.channel_transition.lock().await)
                } else {
                    None
                };
                let (url, change) = {
                    let mut s = self.state.lock().unwrap();
                    match (&s.display, r["step"].as_str()) {
                        (Display::Off, Some("checkout")) if s.checkout.is_none() => {
                            s.checkout = Some(checkout::Store::default());
                            return json!({"ok":true});
                        }
                        (Display::Off, Some("assignment"))
                            if s.boost_room && s.boost_request.is_none() =>
                        {
                            s.boost_request = Some(Vec::new());
                            return json!({"ok":true});
                        }
                        (Display::Off, Some("populate")) if s.boost_room => {
                            s.display = Display::Populated;
                            return json!({"ok":true});
                        }
                        (Display::Populated, Some("channel" | "remove-channel")) => {
                            let Some(change) =
                                channel_visibility.and_then(|v| s.community.channel_change(v))
                            else {
                                return denied();
                            };
                            (DIALOG_UPDATE_URL, change)
                        }
                        (Display::Populated, Some("calls")) => {
                            s.display = Display::CallsRemoved;
                            (
                                CALL_UPDATE_URL,
                                Change::CallHistoryChanged(CallHistoryChanged {}),
                            )
                        }
                        (Display::CallsRemoved, Some("daily")) => {
                            s.display = Display::DailyHeld(CancellationToken::new());
                            (
                                DIALOG_UPDATE_URL,
                                Change::DailyAvailabilityChanged(DailyAvailabilityChanged {
                                    user_id: i64::MAX,
                                }),
                            )
                        }
                        (Display::DailyHeld(gate), Some("empty")) => {
                            gate.cancel();
                            s.display = Display::Empty;
                            return json!({"ok":true});
                        }
                        (Display::Empty, Some("coverage")) => {
                            s.display = Display::ArmExpiry;
                            (
                                DIALOG_UPDATE_URL,
                                Change::MyBoostsChanged(MyBoostsChanged { revision: 8 }),
                            )
                        }
                        (Display::Covered(_, gate), Some("history")) => {
                            gate.cancel();
                            s.display = Display::HistoryUnavailable;
                            return json!({"ok":true});
                        }
                        _ => return denied(),
                    }
                };
                let bytes = prost_types::Any {
                    type_url: url.into(),
                    value: Update {
                        change: Some(change),
                    }
                    .encode_to_vec(),
                }
                .encode_to_vec();
                let live: Vec<_> = hosts
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(Weak::upgrade)
                    .filter(|h| !h.is_closed())
                    .collect();
                let [host] = live.as_slice() else {
                    return denied();
                };
                if host.notify(bytes).await.is_err() {
                    return json!({"ok":false});
                }
                if let Some(visible) = channel_visibility {
                    self.state
                        .lock()
                        .unwrap()
                        .community
                        .commit_channel_visibility(visible);
                }
                json!({"ok":true})
            }
            "account_workflows_boost_room" if fields(r, &["op", "id"]) => {
                self.state.lock().unwrap().boost_room = true;
                json!({"ok":true})
            }
            "account_workflows_saved_ready" if fields(r, &["op", "id"]) => {
                let mut s = self.state.lock().unwrap();
                if !s.saved_ready {
                    s.saved_ready = true;
                    s.saved_ready_transitions += 1;
                }
                json!({"ok":true,"saved_ready":true})
            }
            "account_workflows_hold" | "account_workflows_release"
                if fields(r, &["op", "id", "lane"]) =>
            {
                let mut s = self.state.lock().unwrap();
                let gate = match r["lane"].as_str() {
                    Some("profile") => &mut s.profile,
                    Some("directory") => &mut s.directory,
                    _ => return denied(),
                };
                if op == "account_workflows_hold" {
                    if gate.is_some() {
                        return denied();
                    }
                    *gate = Some(CancellationToken::new());
                } else {
                    let Some(token) = gate.take() else {
                        return denied();
                    };
                    token.cancel();
                }
                json!({"ok":true})
            }
            "account_workflows_snapshot" if fields(r, &["op", "id", "revision", "withheld"]) => {
                let (Some(revision @ (1 | 2)), Some(withheld)) =
                    (r["revision"].as_u64(), r["withheld"].as_bool())
                else {
                    return denied();
                };
                let mut s = self.state.lock().unwrap();
                s.revision = revision as u8;
                s.withheld = withheld;
                json!({"ok":true})
            }
            "account_workflows_replace" if fields(r, &["op", "id"]) => {
                let mut s = self.state.lock().unwrap();
                if s.replacement || !self.first.active() {
                    return denied();
                }
                // The next client must really SendCode/SignIn/Activate on the second authority.
                s.replacement = true;
                json!({"ok":true,"owner":OWNER})
            }
            "account_workflows_revoke_policy" if fields(r, &["op", "id", "denied"]) => {
                let Some(denied) = r["denied"].as_bool() else {
                    return denied();
                };
                self.state.lock().unwrap().deny_revocation = denied;
                json!({"ok":true})
            }
            "account_workflows_hint" if fields(r, &["op", "id", "kind", "user_id"]) => {
                let hint = match r["kind"].as_str() {
                    Some("owner") if r.get("user_id").is_none() => (
                        "UserChanged",
                        UserChanged { user_id: OWNER }.encode_to_vec(),
                    ),
                    Some("peer")
                        if r["user_id"]
                            .as_i64()
                            .is_some_and(|id| (FIRST_PEER..=LAST_PEER).contains(&id)) =>
                    {
                        (
                            "UserChanged",
                            UserChanged {
                                user_id: r["user_id"].as_i64().unwrap(),
                            }
                            .encode_to_vec(),
                        )
                    }
                    Some("contacts") if r.get("user_id").is_none() => {
                        ("ContactsChanged", ContactsChanged {}.encode_to_vec())
                    }
                    Some("preferences") if r.get("user_id").is_none() => (
                        "ContentSettingsChanged",
                        ContentSettingsChanged {}.encode_to_vec(),
                    ),
                    Some("all") if r.get("user_id").is_none() => (
                        "ReconciliationRequired",
                        ReconciliationRequired {}.encode_to_vec(),
                    ),
                    _ => return denied(),
                };
                let bytes = prost_types::Any {
                    type_url: format!("type.googleapis.com/tinkle.v1.{}", hint.0),
                    value: hint.1,
                }
                .encode_to_vec();
                let hosts: Vec<_> = hosts
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(Weak::upgrade)
                    .filter(|h| !h.is_closed())
                    .collect();
                let mut notified = 0;
                for host in hosts {
                    if host.notify(bytes.clone()).await.is_ok() {
                        notified += 1;
                    }
                }
                json!({"notified":notified})
            }
            _ => denied(),
        }
    }
}

fn session(id: &str, current: bool, unconfirmed: bool) -> Session {
    Session {
        id: id.into(),
        device_model: "Fixture device".into(),
        platform: "fixture".into(),
        system_version: "1".into(),
        app_version: "1".into(),
        app_build: "00042".into(),
        created_date: 1700000000,
        active_date: 1700000001,
        current,
        unconfirmed,
        ..Default::default()
    }
}
fn profile(id: i64, s: &State) -> GetUserCompleteResponse {
    GetUserCompleteResponse {
        id,
        name: Some(if id == OWNER {
            format!("Fixture Owner {}", s.revision)
        } else {
            format!("Fixture Peer {id} v{}", s.revision)
        }),
        phone_number: (id == OWNER && !s.withheld).then(|| "+12025550147".into()),
        username: (id == OWNER && !s.withheld).then(|| "fixture_owner".into()),
        about: (!s.withheld).then(|| format!("Fixture details {}", s.revision)),
        // Even IDs omit presence; odd IDs explicitly disclose only unknown, never offline.
        presence: (!s.withheld && id % 2 == 1).then_some(UserPresence {
            status: Some(user_presence::Status::Empty(EmptyStatus {})),
        }),
        ..Default::default()
    }
}
fn read(s: &mut State, current: &str, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
    if let Some(store) = &mut s.checkout {
        if method.starts_with("/tinkle.v1.PaymentsService/") {
            return store.reply(method, bytes);
        }
    }
    if method.starts_with("/tinkle.v1.AnalyticsService/") {
        return analytics::read(method, bytes);
    }
    if let Some(reply) = s.direct.reply(method, bytes) {
        return Some(reply);
    }
    let payment = || Payment {
        payment_id: "renewal".into(),
        product_id: "monthly".into(),
        origin: PaymentOrigin::Apple as i32,
        environment: PaymentEnvironment::Lab as i32,
        state: PaymentState::Succeeded as i32,
        revision: u64::MAX,
        billing_source_id: Some("previous".into()),
        refund_id: Some("reversal".into()),
        amount: Some(PaymentAmount {
            currency: "USD".into(),
            minor_units: i64::MAX,
        }),
        ..Default::default()
    };
    static END: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    let end = *END.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 3600
    });
    let badge = || DailyAvailability {
        user_id: i64::MAX,
        has_active_dailies: true,
        has_unseen_dailies: true,
        next_expiry_at: Some(prost_types::Timestamp {
            seconds: end,
            nanos: 123_000_000,
        }),
    };
    let photo = || SocialMedia {
        file_id: 83,
        kind: Some(social_media::Kind::Photo(ImageMetadata {
            width: 12,
            height: 8,
            format: 1,
            validation: Some(MediaValidation {
                profile: 2,
                version: 1,
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let daily = || Daily {
        daily_id: 81,
        author_id: i64::MAX,
        revision: 1,
        media: Some(photo()),
        published_at: Some(prost_types::Timestamp {
            seconds: end - 86400,
            nanos: 123_000_000,
        }),
        expires_at: badge().next_expiry_at,
        ..Default::default()
    };
    let post = || Post {
        post_id: 81,
        author_id: i64::MAX,
        revision: u64::MAX,
        media: vec![photo()],
        like_count: u64::MAX,
        liked_by_me: true,
        published_at: Some(prost_types::Timestamp {
            seconds: 1700000000,
            nanos: 0,
        }),
        ..Default::default()
    };
    let sticker = || StickerView {
        id: 61,
        kind: 1,
        owner_id: 71,
        file_id: 83,
        asset_version: u64::MAX,
        ..Default::default()
    };
    let waves = || StickerPackDetail {
        id: 91,
        name: "Waves".into(),
        short_name: "waves".into(),
        kind: 1,
        owner_id: 71,
        pack_revision: u64::MAX,
        published: true,
        sticker_count: 1,
        is_installed: true,
        stickers: vec![sticker()],
    };
    Some(match method {
        social::PUBLISH_DAILY if s.boost_room => {
            let r = PublishDailyRequest::decode(bytes).ok()?;
            if !r.also_publish_post
                || r.post_audience.is_some()
                || !r.caption?.text.is_empty()
                || r.audience?.user_ids != [i64::MAX, 7]
                || r.media.is_none()
            {
                return None;
            }
            payload(PublishDailyResponse {
                daily_id: 101,
                post_id: Some(102),
                updates: vec![],
            })
        }
        social::PUBLISH_POST if s.boost_room => {
            let r = PublishPostRequest::decode(bytes).ok()?;
            if r.caption.is_some()
                || r.audience?.mode != 1
                || r.media.len() != 2
                || !matches!(r.media[0].media, Some(social_media_source::Media::Video(_)))
                || !matches!(r.media[1].media, Some(social_media_source::Media::Photo(_)))
            {
                return None;
            }
            match &s.post_attempt {
                None => {
                    s.post_attempt = Some(bytes.to_vec());
                    HandlerOutcome::Payload(vec![8, 103, 8, 103])
                }
                Some(original) if original == bytes => payload(PublishPostResponse {
                    post_id: 103,
                    updates: vec![],
                }),
                _ => return None,
            }
        }
        social::LIST_DAILIES => {
            let r = ListDailiesRequest::decode(bytes).ok()?;
            if r.user_id != i64::MAX || r.page_size != Some(100) || r.page_token.is_some() {
                return None;
            }
            payload(ListDailiesResponse {
                dailies: vec![daily()],
                next_page_token: None,
            })
        }
        social::GET_DAILY if GetDailyRequest::decode(bytes).ok()?.daily_id == 81 => {
            payload(GetDailyResponse {
                daily: Some(daily()),
            })
        }
        social::GET_POST if GetPostRequest::decode(bytes).ok()?.post_id == 81 => {
            payload(GetPostResponse { post: Some(post()) })
        }
        social::LIST_POSTS => {
            let r = ListPostsRequest::decode(bytes).ok()?;
            if r.user_id <= 0 || r.page_size != Some(100) || r.page_token.is_some() {
                return None;
            }
            payload(ListPostsResponse {
                posts: if r.user_id == i64::MAX {
                    vec![post()]
                } else {
                    vec![]
                },
                next_page_token: None,
            })
        }
        social::LIST_POST_FEED => {
            let r = ListPostFeedRequest::decode(bytes).ok()?;
            if r.page_size != Some(100) || r.page_token.is_some() {
                return None;
            }
            payload(ListPostFeedResponse {
                posts: vec![post()],
                next_page_token: None,
            })
        }
        social::LIST_DAILY_ARCHIVE => {
            let r = ListDailyArchiveRequest::decode(bytes).ok()?;
            if r.page_size != Some(100) || r.page_token.is_some() {
                return None;
            }
            payload(ListDailyArchiveResponse::default())
        }
        social::LIST_DAILY_FEED => {
            let req = ListDailyFeedRequest::decode(bytes).ok()?;
            if req.page_size != Some(100) || req.page_token.is_some() {
                return None;
            }
            payload(ListDailyFeedResponse {
                authors: if matches!(
                    s.display,
                    Display::Off | Display::Populated | Display::CallsRemoved
                ) {
                    vec![badge()]
                } else {
                    vec![]
                },
                next_page_token: None,
            })
        }
        social::BATCH_GET_DAILY_AVAILABILITY => {
            let req = BatchGetDailyAvailabilityRequest::decode(bytes).ok()?;
            if req.user_ids != [i64::MAX] {
                return None;
            }
            payload(BatchGetDailyAvailabilityResponse {
                availability: vec![badge()],
            })
        }
        stickers::GET_OWNED_PACKS
            if bytes
                == (GetOwnedPacksRequest {
                    limit: 50,
                    ..Default::default()
                })
                .encode_to_vec() =>
        {
            payload(GetOwnedPacksResponse {
                packs: [94, 93]
                    .map(|id| StickerPackPreview {
                        id,
                        name: format!("Drawing {id}"),
                        short_name: format!("draft{id}"),
                        kind: if id == 94 { 2 } else { 1 },
                        owner_id: OWNER,
                        pack_revision: u64::MAX,
                        ..Default::default()
                    })
                    .to_vec(),
                next_cursor: None,
            })
        }
        stickers::GET_ARCHIVED_PACKS
            if bytes
                == (GetArchivedPacksRequest {
                    limit: 50,
                    ..Default::default()
                })
                .encode_to_vec() =>
        {
            payload(GetArchivedPacksResponse::default())
        }
        stickers::GET_PACK if matches!(GetPackRequest::decode(bytes).ok()?.pack_id, 93 | 94) => {
            let id = GetPackRequest::decode(bytes).ok()?.pack_id;
            payload(GetPackResponse {
                pack: Some(StickerPackDetail {
                    id,
                    name: format!("Drawing {id}"),
                    short_name: format!("draft{id}"),
                    kind: if id == 94 { 2 } else { 1 },
                    owner_id: OWNER,
                    pack_revision: u64::MAX,
                    ..Default::default()
                }),
            })
        }
        stickers::GET_INSTALLED_PACKS if bytes.is_empty() => payload(GetInstalledPacksResponse {
            packs: vec![InstalledPackEntry {
                pack: Some(StickerPackPreview {
                    id: 91,
                    name: "Waves".into(),
                    short_name: "waves".into(),
                    kind: 1,
                    owner_id: 71,
                    pack_revision: u64::MAX,
                    published: true,
                    sticker_count: 1,
                    ..Default::default()
                }),
                installed_at: None,
            }],
        }),
        stickers::GET_PACK if GetPackRequest::decode(bytes).ok()?.pack_id == 91 => {
            payload(GetPackResponse {
                pack: Some(waves()),
            })
        }
        stickers::GET_PACK_BY_SHORT_NAME
            if GetPackByShortNameRequest::decode(bytes).ok()?.short_name == "Waves" =>
        {
            payload(GetPackByShortNameResponse {
                pack: Some(waves()),
            })
        }
        stickers::SEARCH_PACKS => {
            let request = SearchPacksRequest::decode(bytes).ok()?;
            if (
                request.query.as_str(),
                request.offset,
                request.limit,
                request.kind,
            ) != ("waves", 0, 50, 1)
            {
                return None;
            }
            let v = waves();
            payload(SearchPacksResponse {
                packs: vec![StickerPackPreview {
                    id: v.id,
                    kind: v.kind,
                    owner_id: v.owner_id,
                    name: v.name,
                    short_name: v.short_name,
                    pack_revision: v.pack_revision,
                    sticker_count: v.sticker_count,
                    published: v.published,
                    covers: v.stickers,
                }],
                total_count: 1,
            })
        }
        stickers::GET_RECENT_STICKERS if bytes.is_empty() => payload(GetRecentStickersResponse {
            stickers: vec![sticker()],
        }),
        stickers::TOGGLE_FAVORITE_STICKER => {
            let selected = ToggleFavoriteStickerRequest {
                sticker_id: 61,
                is_favorite: true,
            };
            if bytes != selected.encode_to_vec() || s.sticker_favorite {
                return None;
            }
            s.sticker_favorite = true;
            payload(ToggleFavoriteStickerResponse {
                success: true,
                is_favorited: true,
                updates: vec![],
            })
        }
        stickers::GET_FAVORITE_STICKERS if bytes.is_empty() => {
            payload(GetFavoriteStickersResponse {
                stickers: s.sticker_favorite.then(sticker).into_iter().collect(),
            })
        }
        stickers::GET_STICKER_ASSETS => {
            let owned = StickerView {
                id: 63,
                owner_id: OWNER,
                file_id: 85,
                representation_revision: Some(3),
                ..sticker()
            };
            if bytes
                == (GetStickerAssetsRequest {
                    asset_ids: vec![63],
                    ..Default::default()
                })
                .encode_to_vec()
                || bytes
                    == (GetStickerAssetsRequest {
                        references: vec![AssetReference {
                            asset_id: 63,
                            asset_version: u64::MAX,
                        }],
                        ..Default::default()
                    })
                    .encode_to_vec()
            {
                return Some(payload(GetStickerAssetsResponse {
                    assets: vec![owned],
                }));
            }
            // The owned pin joins the installed pin on the next catalog sweep.
            let mut assets = vec![sticker()];
            if s.sticker_favorite {
                assets.push(owned);
            }
            let exact = GetStickerAssetsRequest {
                references: assets
                    .iter()
                    .map(|v| AssetReference {
                        asset_id: v.id,
                        asset_version: v.asset_version,
                    })
                    .collect(),
                ..Default::default()
            };
            if bytes != exact.encode_to_vec() {
                return None;
            }
            payload(GetStickerAssetsResponse { assets })
        }
        u::GET_USER_COMPLETE => {
            let id = GetUserCompleteRequest::decode(bytes).ok()?.user_id;
            if id != OWNER && !(FIRST_PEER..=LAST_PEER).contains(&id) {
                return Some(HandlerOutcome::error(
                    ErrorCode::NotFound,
                    "fixture user unavailable",
                ));
            }
            payload(profile(id, s))
        }
        u::GET_USERS => {
            let r = GetUsersRequest::decode(bytes).ok()?;
            if r.users.is_empty() || r.users.len() > 100 || r.users.iter().any(|u| u.user_id <= 0) {
                return None;
            }
            payload(GetUsersResponse {
                users: r
                    .users
                    .into_iter()
                    .map(|u| {
                        let id = u.user_id;
                        User {
                            user_type: Some(
                                if id != OWNER
                                    && (!(FIRST_PEER..=LAST_PEER).contains(&id) || s.withheld)
                                {
                                    user::UserType::Empty(user::Empty { id })
                                } else {
                                    let p = profile(id, s);
                                    user::UserType::Data(user::UserData {
                                        id,
                                        name: p.name,
                                        phone_number: p.phone_number,
                                        presence: p.presence,
                                        ..Default::default()
                                    })
                                },
                            ),
                        }
                    })
                    .collect(),
            })
        }
        c::GET_CONTACTS => {
            if GetContactsRequest::decode(bytes).ok()?.hash != 0 {
                return None;
            }
            payload(GetContactsResponse {
                saved_count: PEER_COUNT as i32,
                contacts: (FIRST_PEER..=LAST_PEER)
                    .map(|id| Contact {
                        user_id: id,
                        first_name: format!("Fixture Contact {id}"),
                        last_name: None,
                        phone: format!("+1202555{id:04}"),
                        custom_id: format!("fixture-contact-{id}"),
                    })
                    .collect(),
            })
        }
        c::GET_SAVED => {
            GetSavedRequest::decode(bytes).ok()?;
            if s.saved_ready {
                payload(GetSavedResponse::default())
            } else {
                HandlerOutcome::error(ErrorCode::Unavailable, "fixture saved contacts unavailable")
            }
        }
        c::GET_BLOCKED => {
            let r = GetBlockedRequest::decode(bytes).ok()?;
            if r.offset < 0 || !(1..=100).contains(&r.limit) {
                return None;
            }
            payload(GetBlockedResponse::default())
        }
        a::GET_SESSIONS => {
            GetSessionsRequest::decode(bytes).ok()?;
            payload(GetSessionsResponse {
                sessions: vec![
                    session(current, true, current == REPLACEMENT),
                    session(REVIEW, false, !s.reviewed),
                    session(CONFIRMED, false, false),
                ]
                .into_iter()
                .filter(|session| !s.revoked.contains(&session.id))
                .collect(),
            })
        }
        a::CONFIRM_SESSION => {
            let id = ConfirmSessionRequest::decode(bytes).ok()?.session_id;
            if !tinkle_sdk_schema::sync::session_id(&id) {
                return None;
            }
            if current != CURRENT || id == current {
                return Some(HandlerOutcome::error(
                    ErrorCode::FailedPrecondition,
                    "fixture review not eligible",
                ));
            }
            if ![REVIEW, CONFIRMED].contains(&id.as_str()) || s.revoked.contains(&id) {
                return Some(HandlerOutcome::error(
                    ErrorCode::NotFound,
                    "fixture session unavailable",
                ));
            }
            if id == REVIEW {
                s.reviewed = true;
            }
            payload(ConfirmSessionResponse {
                session: Some(session(&id, false, false)),
                updates: vec![],
            })
        }
        a::REVOKE_SESSION => {
            let id = RevokeSessionRequest::decode(bytes).ok()?.session_id;
            if !tinkle_sdk_schema::sync::session_id(&id) {
                return None;
            }
            if id == current {
                return Some(HandlerOutcome::error(
                    ErrorCode::Unimplemented,
                    "fixture only revokes linked sessions",
                ));
            }
            if s.deny_revocation {
                return Some(HandlerOutcome::error(
                    ErrorCode::PermissionDenied,
                    "fixture revocation denied",
                ));
            }
            let revoked =
                [REVIEW, CONFIRMED].contains(&id.as_str()) && s.revoked.insert(id.clone());
            if revoked {
                s.revocation_mutations += 1;
            }
            payload(RevokeSessionResponse {
                revoked,
                updates: if revoked {
                    vec![Update {
                        change: Some(update::Change::SessionChanged(SessionChanged {
                            session_id: id,
                        })),
                    }]
                } else {
                    vec![]
                },
            })
        }
        a::GET_PRIVACY => {
            let kind = GetPrivacyRequest::decode(bytes).ok()?.kind;
            if !(1..=6).contains(&kind) {
                return None;
            }
            payload(GetPrivacyResponse {
                setting: Some(PrivacySetting {
                    kind,
                    allow_value: 2,
                    rules: vec![],
                }),
            })
        }
        a::GET_NOTIFICATION_SETTINGS => {
            GetNotificationSettingsRequest::decode(bytes).ok()?;
            payload(GetNotificationSettingsResponse {
                settings: (1..=3)
                    .map(|scope| NotificationSetting {
                        scope,
                        enabled: Some(true),
                        preview: Some(false),
                        sound: String::new(),
                    })
                    .collect(),
            })
        }
        a::GET_CONTENT_SETTINGS => {
            GetContentSettingsRequest::decode(bytes).ok()?;
            payload(GetContentSettingsResponse {
                settings: Some(ContentSettings { scopes: vec![] }),
            })
        }
        a::GET_PROFILE_PHOTOS => {
            if GetProfilePhotosRequest::decode(bytes)
                .ok()?
                .user_id
                .is_some()
            {
                return None;
            }
            payload(GetProfilePhotosResponse {
                photos: vec![],
                selected_photo_id: Some(0),
                gallery_revision: Some(1),
            })
        }
        m::GET_DIALOGS => {
            GetDialogsRequest::decode(bytes).ok()?;
            let mut page = GetDialogsResponse::default();
            if s.boost_room {
                page.dialogs.push(Dialog {
                    target: Some(Target {
                        kind: Some(target::Kind::ChatId(7)),
                    }),
                    top_message: 1,
                    ..Default::default()
                });
                page.chats.push(community::group());
            }
            payload(page)
        }
        tinkle_sdk_schema::methods::boostsservice::GET_BOOST_STATUS if s.boost_room => {
            let req = GetBoostStatusRequest::decode(bytes).ok()?;
            if req.target?.room != Some(room_query_target::Room::ChatId(7)) {
                return None;
            }
            payload(GetBoostStatusResponse {
                revision: u64::MAX,
                active_boost_count: 2,
                shared_pin_limit: 5,
            })
        }
        tinkle_sdk_schema::methods::boostsservice::LIST_BOOSTS if s.boost_room => {
            let req = ListBoostsRequest::decode(bytes).ok()?;
            if req.target?.room != Some(room_query_target::Room::ChatId(7)) || req.page_size != 25 {
                return None;
            }
            let (user, next) = match req.page_token.as_str() {
                "" => (51, "fixture-next"),
                "fixture-next" => (52, ""),
                _ => return None,
            };
            payload(ListBoostsResponse {
                revision: u64::MAX,
                user_ids: vec![user],
                next_page_token: next.into(),
            })
        }
        tinkle_sdk_schema::methods::boostsservice::GET_USER_BOOSTS if s.boost_room => {
            let req = GetUserBoostsRequest::decode(bytes).ok()?;
            if req.target?.room != Some(room_query_target::Room::ChatId(7)) || req.user_id != 53 {
                return None;
            }
            payload(GetUserBoostsResponse {
                revision: u64::MAX,
                boosting: false,
            })
        }
        m::GET_RECENT_REACTIONS => {
            GetRecentReactionsRequest::decode(bytes).ok()?;
            payload(GetRecentReactionsResponse::default())
        }
        tinkle_sdk_schema::methods::callsservice::SET_CALL_RATING
            if matches!(s.display, Display::Populated) =>
        {
            let rating = SetCallRatingRequest::decode(bytes).ok()?;
            if rating.stars != 4
                || rating.call?.kind != Some(call_reference::Kind::CallId(i64::MAX))
            {
                return None;
            }
            payload(SetCallRatingResponse {})
        }
        tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALL_INVITATIONS if !s.boost_room => {
            let request = ListGroupCallInvitationsRequest::decode(bytes).ok()?;
            if request.page_size != 100 || !request.page_token.is_empty() {
                return None;
            }
            payload(ListGroupCallInvitationsResponse {
                revision: 1,
                ..Default::default()
            })
        }
        tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALLS
        | tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALL_INVITATIONS
        | tinkle_sdk_schema::methods::callsservice::SET_GROUP_CALL_START_REMINDER
        | tinkle_sdk_schema::methods::callsservice::DECLINE_GROUP_CALL_INVITATION
        | tinkle_sdk_schema::methods::callsservice::JOIN_GROUP_CALL
        | tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALL_PARTICIPANTS
        | tinkle_sdk_schema::methods::callsservice::GET_GROUP_CALL_CONNECTION
        | tinkle_sdk_schema::methods::callsservice::LIST_CALL_PRESENTATIONS
        | tinkle_sdk_schema::methods::callsservice::NEGOTIATE_GROUP_CALL_CONNECTION
        | tinkle_sdk_schema::methods::callsservice::SET_GROUP_CALL_MEDIA_STATE
        | tinkle_sdk_schema::methods::callsservice::LEAVE_GROUP_CALL
        | tinkle_sdk_schema::methods::callsservice::GET_GROUP_CALL
            if s.boost_room =>
        {
            s.room_calls.reply(method, bytes)?
        }
        tinkle_sdk_schema::methods::callsservice::LIST_CALL_HISTORY => {
            let req = ListCallHistoryRequest::decode(bytes).ok()?;
            if req.page_token.is_some() || req.page_size != Some(100) {
                return None;
            }
            if !matches!(s.display, Display::Off | Display::Populated) {
                return Some(payload(ListCallHistoryResponse::default()));
            }
            payload(ListCallHistoryResponse {
                entries: vec![CallHistoryEntry {
                    call: Some(CallReference {
                        kind: Some(call_reference::Kind::CallId(i64::MAX)),
                    }),
                    target: Some(Target {
                        kind: Some(target::Kind::UserId(73)),
                    }),
                    direction: 1,
                    media_kind: 2,
                    created_at: Some(prost_types::Timestamp {
                        seconds: 100,
                        nanos: 0,
                    }),
                    ended: Some(CallEnded {
                        reason: 4,
                        ended_at: Some(prost_types::Timestamp {
                            seconds: 107,
                            nanos: 123_000_000,
                        }),
                        duration_seconds: None,
                    }),
                }],
                next_page_token: None,
            })
        }
        tinkle_sdk_schema::methods::callsservice::LIST_ACTIVE_CALLS => {
            ListActiveCallsRequest::decode(bytes).ok()?;
            let mut response = ListActiveCallsResponse::default();
            if matches!(s.display, Display::Populated) {
                response.calls.push(Call {
                    call_id: 74,
                    caller_id: 73,
                    callee_id: OWNER,
                    requested_media: 2,
                    profile: 1,
                    created_at: Some(prost_types::Timestamp {
                        seconds: 110,
                        nanos: 0,
                    }),
                    revision: 4,
                    state: Some(call::State::Active(CallActive {
                        started_at: Some(prost_types::Timestamp {
                            seconds: 115,
                            nanos: 0,
                        }),
                    })),
                    ..Default::default()
                });
            }
            payload(response)
        }
        tinkle_sdk_schema::methods::paymentsservice::GET_INVOICE => {
            if GetInvoiceRequest::decode(bytes).ok()?.invoice_id != "delivery" {
                return None;
            }
            payload(GetInvoiceResponse {
                invoice: Some(Invoice {
                    invoice_id: "delivery".into(),
                    product_id: "parcel".into(),
                    environment: PaymentEnvironment::Lab as i32,
                    origin: PaymentOrigin::OtherInvoice as i32,
                    expires_at: 4_102_444_800,
                    amount: Some(PaymentAmount {
                        currency: "USD".into(),
                        minor_units: i64::MAX,
                    }),
                }),
            })
        }
        tinkle_sdk_schema::methods::paymentsservice::LIST_PAYMENTS => {
            let q = ListPaymentsRequest::decode(bytes).ok()?;
            if q.limit != 100 || !q.cursor.is_empty() {
                return None;
            }
            if matches!(s.display, Display::HistoryUnavailable) {
                return Some(HandlerOutcome::error(
                    ErrorCode::Unimplemented,
                    "no history",
                ));
            }
            payload(ListPaymentsResponse {
                payments: vec![payment()],
                ..Default::default()
            })
        }
        tinkle_sdk_schema::methods::paymentsservice::GET_PAYMENT => {
            let q = GetPaymentRequest::decode(bytes).ok()?;
            if q.lookup != Some(get_payment_request::Lookup::PaymentId("renewal".into())) {
                return None;
            }
            payload(GetPaymentResponse {
                outcome: Some(get_payment_response::Outcome::Payment(payment())),
                ..Default::default()
            })
        }
        tinkle_sdk_schema::methods::paymentsservice::GET_PAYMENT_RECEIPT => {
            if GetPaymentReceiptRequest::decode(bytes).ok()?.payment_id != "renewal" {
                return None;
            }
            payload(GetPaymentReceiptResponse {
                payment: Some(payment()),
                settled_at: 123,
            })
        }
        tinkle_sdk_schema::methods::paymentsservice::GET_REFUND => {
            let q = GetRefundRequest::decode(bytes).ok()?;
            if q.lookup != Some(get_refund_request::Lookup::RefundId("reversal".into())) {
                return None;
            }
            payload(GetRefundResponse {
                refund: Some(Refund {
                    payment_id: "renewal".into(),
                    refund_id: "reversal".into(),
                    state: RefundState::Succeeded as i32,
                    revision: u64::MAX - 1,
                }),
            })
        }
        tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS if bytes.is_empty() => {
            // Hold the automatic post-expiry observation until Swift sees history alone.
            let (revision, until) = match s.display {
                Display::ArmExpiry => {
                    let end = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()?
                        .as_secs() as i64
                        + 6;
                    s.display = Display::Covered(end, CancellationToken::new());
                    (2, Some(end))
                }
                Display::Covered(..) | Display::HistoryUnavailable => (3, None),
                _ => (1, None),
            };
            payload(GetMyEntitlementsResponse {
                entitlements: Some(MyEntitlements {
                    environment: PaymentEnvironment::Lab as i32,
                    revision,
                    premium_until: until,
                    billing_sources: vec![PremiumBillingSource {
                        billing_source_id: "previous".into(),
                        origin: PaymentOrigin::Apple as i32,
                        product_id: "monthly".into(),
                        state: if until.is_some() {
                            PremiumSourceState::Covered
                        } else {
                            PremiumSourceState::NotCovered
                        } as i32,
                        covered_until: until,
                        auto_renews: Some(false),
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            })
        }
        tinkle_sdk_schema::methods::boostsservice::APPLY_BOOSTS if s.boost_room => {
            let original = s.boost_request.as_mut()?;
            let request = ApplyBoostsRequest::decode(bytes).ok()?;
            let target = RoomQueryTarget {
                room: Some(room_query_target::Room::ChannelId(7)),
            };
            if request.expected_revision != 6
                || request.request_id.is_empty()
                || request.assignment != Some(apply_boosts_request::Assignment::Target(target))
                || (!original.is_empty() && original != bytes)
            {
                return None;
            }
            *original = bytes.to_vec();
            HandlerOutcome::error(ErrorCode::Aborted, "inventory revision changed")
        }
        tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS if bytes.is_empty() => {
            let (revision, slot) = match s.display {
                Display::Off if s.boost_request.as_ref().is_some_and(Vec::is_empty) => (
                    6,
                    Some(BoostSlot {
                        expires_at: 4_102_444_800,
                        target: Some(RoomQueryTarget {
                            room: Some(room_query_target::Room::ChatId(7)),
                        }),
                    }),
                ),
                Display::Covered(expires_at, _) => (
                    8,
                    Some(BoostSlot {
                        expires_at,
                        target: None,
                    }),
                ),
                Display::HistoryUnavailable => (9, None),
                _ => (7, None),
            };
            payload(GetMyBoostsResponse {
                my_boosts: Some(MyBoosts { revision, slot }),
            })
        }
        tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION if bytes.is_empty() => {
            payload(GetBoostConfigurationResponse {
                extra_shared_pins: 3,
            })
        }
        h::GET_UPDATE_INFO
        | h::GET_SUPPORT
        | h::GET_INVITE_TEXT
        | h::GET_TERMS_OF_SERVICE_UPDATE
        | h::GET_COUNTRY_LIST
        | h::GET_TIMEZONE_LIST => return super::mobile_acceptance::help_reference(method, bytes),
        tinkle_sdk_schema::methods::helpservice::GET_CONFIG => {
            GetConfigRequest::decode(bytes).ok()?;
            payload(GetConfigResponse {
                expires: 60,
                dc_options: vec![],
            })
        }
        tinkle_sdk_schema::methods::helpservice::GET_APP_CONFIG => {
            let r = GetAppConfigRequest::decode(bytes).ok()?;
            payload(GetAppConfigResponse {
                hash: 1,
                config: (r.hash != Some(1)).then(AppConfigData::default),
            })
        }
        conn::KEEP_ALIVE => payload(KeepAliveResponse {
            sequence: KeepAliveRequest::decode(bytes).ok()?.sequence,
        }),
        bots::LIST_OWNED_BOTS if !s.boost_room && bytes.is_empty() => {
            payload(ListOwnedBotsResponse::default())
        }
        m::GET_CHAT_DETAILS
        | m::GET_ROOM_MEMBERS
        | m::SET_HISTORY_TTL
        | channels::GET_CHANNELS
        | channels::GET_FULL_CHANNEL
        | channels::GET_PARTICIPANT
        | channels::GET_PARTICIPANTS
        | channels::GET_JOIN_REQUESTS
        | channels::CHECK_USERNAME
        | channels::HIDE_JOIN_REQUEST
        | bots::LIST_OWNED_BOTS
        | bots::CAN_MESSAGE_ME
        | bots::GET_BOT_PROFILE
        | bots::GET_LAUNCH_TARGET
        | bots::GET_COMMANDS
        | bots::SET_COMMANDS
            if s.boost_room =>
        {
            s.community.reply(method, bytes)?
        }
        _ => {
            return Some(HandlerOutcome::error(
                ErrorCode::Unimplemented,
                "outside account workflows fixture scope",
            ))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_decoded_envelope_counts_outer_and_nested_before_label_rejection() {
        let f = Fixture::default();
        let initialized = AtomicBool::new(false);
        let known = InitConnectRequest {
            client: None,
            method: u::GET_USERS.into(),
            payload: vec![0xff].into(),
        }
        .encode_to_vec();
        let unknown = InitConnectRequest {
            client: None,
            method: "/not/a/public/method".into(),
            payload: vec![0xff].into(),
        }
        .encode_to_vec();
        for (bytes, inner) in [
            (vec![0xff], None),
            (known, Some(u::GET_USERS)),
            (unknown, Some("unknown")),
        ] {
            let before = f.snapshot()["total"].as_u64().unwrap() as usize;
            let result = f
                .dispatch(
                    &f.authority(),
                    Mode::Bootstrap,
                    1,
                    &initialized,
                    conn::INIT_CONNECT,
                    &bytes,
                    CancelToken::new(),
                )
                .await;
            assert!(matches!(
                result,
                HandlerOutcome::Error {
                    code: ErrorCode::InvalidArgument,
                    ..
                }
            ));
            assert!(!initialized.load(Ordering::SeqCst));
            let trace = f.snapshot();
            let entries = trace["attempts"].as_array().unwrap();
            let tail = &entries[before..];
            assert_eq!(tail.len(), 1 + usize::from(inner.is_some()));
            assert_eq!(tail[0]["method"], conn::INIT_CONNECT);
            assert_eq!(tail[0]["nested"], false);
            if let Some(method) = inner {
                assert_eq!(tail[1]["method"], method);
                assert_eq!(tail[1]["nested"], true);
            }
            assert_eq!(trace["total"], entries.len());
            assert!(tail.iter().all(|e| e["status"] == "error"));
            for (index, event) in entries.iter().enumerate() {
                assert_eq!(event["sequence"], index + 1);
            }
            assert!(!trace.to_string().contains("/not/a/public/method"));
        }
    }

    #[test]
    fn bounded_attempts_keep_total_and_sanitize_unknown_paths_even_on_drop() {
        let f = Fixture::default();
        for _ in 0..MAX_ATTEMPTS + 2 {
            drop(f.attempt(Mode::Bootstrap, 1, "/not/a/public/method", false, &[0xff]));
        }
        let trace = f.snapshot();
        assert_eq!(trace["total"], MAX_ATTEMPTS + 2);
        assert_eq!(trace["attempts"].as_array().unwrap().len(), MAX_ATTEMPTS);
        assert_eq!(trace["overflow"], true);
        assert!(trace["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["method"] == "unknown" && r["status"] == "cancelled"));
    }
}
