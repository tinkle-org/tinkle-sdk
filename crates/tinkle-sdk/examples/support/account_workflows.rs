//! Opt-in account acceptance, using the existing enrollment authority and pinned wire types.
//! Control contract: create {mobile_acceptance:true,account_workflows:true}.
//! All account_workflows_* controls require id. hold/release take lane=profile|directory;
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
        accountservice as a, authservice, connectionservice as conn, contactsservice as c,
        messagesservice as m, usersservice as u,
    },
    proto::*,
};
use tokio_util::sync::CancellationToken;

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
}
struct State {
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
impl Default for Fixture {
    fn default() -> Self {
        Self {
            first: Authority::default(),
            second: Authority::second_device(),
            state: Mutex::new(State {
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
    Some(match method {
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
            payload(GetDialogsResponse::default())
        }
        m::GET_RECENT_REACTIONS => {
            GetRecentReactionsRequest::decode(bytes).ok()?;
            payload(GetRecentReactionsResponse::default())
        }
        tinkle_sdk_schema::methods::callsservice::LIST_ACTIVE_CALLS => {
            ListActiveCallsRequest::decode(bytes).ok()?;
            payload(ListActiveCallsResponse::default())
        }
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
