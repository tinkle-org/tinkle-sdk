//! One synthetic sign-in and conversation per gateway. No external account or SMS service.
use prost::Message as Wire;
use std::sync::{Arc, Mutex};
use syntra_core::{
    secure_channel::{self, Context, KeyStore, Mode, Secret32},
    ErrorCode,
};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{
        accountservice, authservice, boostsservice, botsservice, callsservice, connectionservice,
        helpservice as h, messagesservice, paymentsservice, socialservice, stickersservice,
        usersservice,
    },
    proto::*,
};

const PHONE: &str = "+12025550147";
const NEW_PHONE: &str = "+12025550148";
const ME: i64 = 42;
const PEER: i64 = 71;

#[derive(Default)]
struct State {
    push_fixture: bool,
    content: ContentSettings,
    phone_challenge: Option<String>,
    phone_changed: bool,
    challenged: bool,
    candidate: Option<(bytes::Bytes, DeviceEnrollment)>,
    retired: Option<DeviceEnrollmentReference>,
    sent: Option<Message>,
    text_request: Option<Vec<u8>>,
    draft: Option<DraftMessage>,
    draft_revision: i64,
    read_id: i64,
    awaiting_restore_probe: bool,
}

impl State {
    fn active(&self) -> bool {
        self.candidate
            .as_ref()
            .is_some_and(|(_, e)| e.state == DeviceEnrollmentState::Active as i32 && unexpired(e))
    }

    /// Recovery and activation authorize the same retained operation, never a session alone.
    fn authorized_candidate(
        &mut self,
        operation: &str,
        capability: &[u8],
    ) -> Option<&mut DeviceEnrollment> {
        let (secret, e) = self.candidate.as_mut()?;
        (operation == e.operation_id
            && capability.len() == 32
            && capability == secret.as_ref()
            && matches!(
                e.state(),
                DeviceEnrollmentState::Staged | DeviceEnrollmentState::Active
            )
            && unexpired(e))
        .then_some(e)
    }
}

// This fixture's recovery window ends at the original key deadline.
fn unexpired(e: &DeviceEnrollment) -> bool {
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    e.expires_at.is_some_and(|at| {
        (at.seconds, at.nanos) > (now.as_secs() as i64, now.subsec_nanos() as i32)
    })
}

#[derive(Clone)]
pub struct Authority(Arc<Mutex<State>>, Account);

#[derive(Clone, Copy)]
struct Account {
    id: i64,
    phone: &'static str,
    peer: i64,
    session: &'static str,
}

impl Default for Authority {
    fn default() -> Self {
        Self::for_user(ME)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_cannot_read_account_data_and_only_the_fixture_phone_gets_a_challenge() {
        let fixture = Authority::default();
        assert!(fixture
            .dispatch(Mode::Bootstrap, messagesservice::GET_DIALOGS, &[])
            .is_none());
        for (phone, accepted) in [("", false), (NEW_PHONE, false), (PHONE, true)] {
            assert_eq!(challenge(&fixture, phone).is_some(), accepted);
        }
        let other = Authority::default();
        assert!(!other.0.lock().unwrap().challenged);
    }

    #[test]
    fn paired_accounts_do_not_share_phone_challenges_or_returning_credentials() {
        verify_devices(Authority::default(), Authority::paired_sender(), false);
    }

    #[test]
    fn paired_same_owner_requires_independent_activation_and_keys() {
        verify_devices(Authority::default(), Authority::second_device(), true);
    }

    fn challenge(fixture: &Authority, phone: &str) -> Option<SendCodeResponse> {
        let req = SendCodeRequest {
            phone_number: phone.into(),
            lang_code: "en".into(),
        };
        let reply = fixture.dispatch(
            Mode::Bootstrap,
            authservice::SEND_CODE,
            &req.encode_to_vec(),
        )?;
        Some(SendCodeResponse::decode(reply.as_slice()).unwrap())
    }

    fn sign_in_request(fixture: &Authority) -> SignInRequest {
        let phone = fixture.1.phone;
        SignInRequest {
            phone_number: phone.into(),
            code: "123456".into(),
            verification_id: challenge(fixture, phone).unwrap().verification_id,
            operation_id: format!("11111111-1111-4111-8111-{}", &fixture.1.session[24..]),
            resume_secret: rand::random::<[u8; 32]>().to_vec().into(),
        }
    }

    fn stage(fixture: &Authority) -> (ResumeEnrollmentRequest, DeviceEnrollment) {
        let req = sign_in_request(fixture);
        let resume = ResumeEnrollmentRequest {
            operation_id: req.operation_id.clone(),
            resume_secret: req.resume_secret.clone(),
        };
        let reply = fixture
            .dispatch(Mode::Bootstrap, authservice::SIGN_IN, &req.encode_to_vec())
            .unwrap();
        let e = SignInResponse::decode(reply.as_slice())
            .unwrap()
            .enrollment
            .unwrap();
        (resume, e)
    }

    #[test]
    fn sign_in_retries_redeliver_only_the_exact_staged_operation() {
        let fixture = Authority::default();
        let req = sign_in_request(&fixture);
        let sign_in = |r: &SignInRequest| {
            fixture.reply(Mode::Bootstrap, authservice::SIGN_IN, &r.encode_to_vec())
        };
        let HandlerOutcome::Payload(first) = sign_in(&req) else {
            panic!("expected initial delivery")
        };
        let mut expected = SignInResponse::decode(first.as_slice())
            .unwrap()
            .enrollment
            .unwrap();
        let recovery = ResumeEnrollmentRequest {
            operation_id: req.operation_id.clone(),
            resume_secret: req.resume_secret.clone(),
        };
        let mut wrong_secret = req.resume_secret.to_vec();
        wrong_secret[31] ^= 1;
        let changed = [
            SignInRequest {
                phone_number: NEW_PHONE.into(),
                ..req.clone()
            },
            SignInRequest {
                verification_id: "other".into(),
                ..req.clone()
            },
            SignInRequest {
                code: "654321".into(),
                ..req.clone()
            },
            SignInRequest {
                operation_id: expected.session_id.clone(),
                ..req.clone()
            },
            SignInRequest {
                resume_secret: wrong_secret.into(),
                ..req.clone()
            },
        ];
        let reject_changes = || {
            for bad in &changed {
                assert!(matches!(sign_in(bad), HandlerOutcome::Error {
                    code: ErrorCode::AlreadyExists, message
                } if message == "enrollment conflict"));
            }
            assert!(matches!(
                fixture.reply(Mode::Returning, authservice::SIGN_IN, &req.encode_to_vec()),
                HandlerOutcome::Error { .. }
            ));
        };
        reject_changes();
        assert!(matches!(sign_in(&req), HandlerOutcome::Payload(body) if body == first));
        assert!(fixture.lookup(&returning_context(&expected)).is_err());
        assert!(resume(&fixture, &recovery) == expected);

        activate(&fixture, &activation(&recovery, &expected)).unwrap();
        expected.state = DeviceEnrollmentState::Active as i32;
        fixture.expect_disposition_probe();
        reject_changes();
        assert!(matches!(sign_in(&req), HandlerOutcome::Error {
            code: ErrorCode::FailedPrecondition, message
        } if message == "enrollment already active"));
        assert!(resume(&fixture, &recovery) == expected);
        assert!(!fixture.active());
        assert!(fixture.retire_current());
        assert!(matches!(sign_in(&req), HandlerOutcome::Error { .. }));
    }

    fn activation(
        req: &ResumeEnrollmentRequest,
        e: &DeviceEnrollment,
    ) -> ActivateEnrollmentRequest {
        ActivateEnrollmentRequest {
            operation_id: req.operation_id.clone(),
            session_id: e.session_id.clone(),
            handle: e.handle.clone(),
            enrollment_epoch: e.enrollment_epoch,
            scope: e.scope,
            resume_secret: req.resume_secret.clone(),
        }
    }

    fn activate(fixture: &Authority, req: &ActivateEnrollmentRequest) -> Option<Vec<u8>> {
        fixture.dispatch(
            Mode::Bootstrap,
            authservice::ACTIVATE_ENROLLMENT,
            &req.encode_to_vec(),
        )
    }

    fn active_fixture() -> Authority {
        let fixture = Authority::default();
        let (req, e) = stage(&fixture);
        activate(&fixture, &activation(&req, &e)).unwrap();
        fixture
    }

    #[test]
    fn foreground_display_fixtures_require_active_owner_and_bounded_first_read() {
        let active = active_fixture();
        let inactive = Authority::default();
        for (method, request) in [
            (
                h::GET_UPDATE_INFO,
                GetUpdateInfoRequest {
                    source: "host".into(),
                }
                .encode_to_vec(),
            ),
            (
                h::GET_UPDATE_INFO,
                GetUpdateInfoRequest {
                    source: "ios".into(),
                }
                .encode_to_vec(),
            ),
            (h::GET_SUPPORT, vec![]),
            (h::GET_INVITE_TEXT, vec![]),
            (h::GET_TERMS_OF_SERVICE_UPDATE, vec![]),
            (
                h::GET_COUNTRY_LIST,
                GetCountryListRequest {
                    lang_code: "en".into(),
                    hash: None,
                }
                .encode_to_vec(),
            ),
            (
                h::GET_TIMEZONE_LIST,
                GetTimezoneListRequest {
                    lang_code: "en".into(),
                    hash: None,
                }
                .encode_to_vec(),
            ),
            (boostsservice::GET_MY_BOOSTS, vec![]),
            (boostsservice::GET_BOOST_CONFIGURATION, vec![]),
            (paymentsservice::GET_MY_ENTITLEMENTS, vec![]),
            (
                paymentsservice::LIST_PAYMENTS,
                ListPaymentsRequest {
                    limit: 100,
                    cursor: Default::default(),
                }
                .encode_to_vec(),
            ),
            (
                socialservice::LIST_DAILY_FEED,
                ListDailyFeedRequest {
                    page_size: Some(100),
                    page_token: None,
                }
                .encode_to_vec(),
            ),
            (
                callsservice::LIST_CALL_HISTORY,
                ListCallHistoryRequest {
                    page_size: Some(100),
                    page_token: None,
                }
                .encode_to_vec(),
            ),
            (callsservice::LIST_ACTIVE_CALLS, vec![]),
            (
                callsservice::LIST_GROUP_CALL_INVITATIONS,
                ListGroupCallInvitationsRequest {
                    page_size: 100,
                    page_token: String::new(),
                }
                .encode_to_vec(),
            ),
            (botsservice::LIST_OWNED_BOTS, vec![]),
            (stickersservice::GET_INSTALLED_PACKS, vec![]),
            (
                stickersservice::GET_OWNED_PACKS,
                GetOwnedPacksRequest {
                    limit: 50,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            (
                stickersservice::GET_ARCHIVED_PACKS,
                GetArchivedPacksRequest {
                    limit: 50,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            (stickersservice::GET_RECENT_STICKERS, vec![]),
            (stickersservice::GET_FAVORITE_STICKERS, vec![]),
        ] {
            assert!(inactive
                .dispatch(Mode::Returning, method, &request)
                .is_none());
            assert!(active.dispatch(Mode::Bootstrap, method, &request).is_none());
            assert!(active.dispatch(Mode::Returning, method, &[255]).is_none());
            assert!(active.dispatch(Mode::Returning, method, &request).is_some());
        }
    }

    #[test]
    fn help_reference_rejects_unmodeled_platform_and_conditional_lists() {
        let active = active_fixture();
        for (method, request) in [
            (
                h::GET_UPDATE_INFO,
                GetUpdateInfoRequest {
                    source: "unknown".into(),
                }
                .encode_to_vec(),
            ),
            (
                h::GET_COUNTRY_LIST,
                GetCountryListRequest {
                    lang_code: "en".into(),
                    hash: Some(1),
                }
                .encode_to_vec(),
            ),
            (
                h::GET_TIMEZONE_LIST,
                GetTimezoneListRequest {
                    lang_code: "en".into(),
                    hash: Some(1),
                }
                .encode_to_vec(),
            ),
        ] {
            assert!(active.dispatch(Mode::Returning, method, &request).is_none());
        }
    }

    #[test]
    fn content_settings_toggle_in_both_directions_only_for_the_active_owner() {
        use accountservice::{GET_CONTENT_SETTINGS, SET_CONTENT_SETTING};
        let fixture = active_fixture();
        let other = Authority::paired_sender();
        let (req, e) = stage(&other);
        let sensitive = ContentScope::Sensitive as i32;
        let toggle = SetContentSettingRequest {
            scopes: vec![sensitive],
        }
        .encode_to_vec();
        for (method, body) in [
            (GET_CONTENT_SETTINGS, &[][..]),
            (SET_CONTENT_SETTING, &toggle[..]),
        ] {
            assert!(fixture.dispatch(Mode::Bootstrap, method, body).is_none());
            assert!(other.dispatch(Mode::Returning, method, body).is_none());
        }
        activate(&other, &activation(&req, &e)).unwrap();
        let read = |owner: &Authority| {
            let bytes = owner
                .dispatch(Mode::Returning, GET_CONTENT_SETTINGS, &[])
                .unwrap();
            GetContentSettingsResponse::decode(bytes.as_slice())
                .unwrap()
                .settings
                .unwrap()
                .scopes
        };
        assert!(read(&fixture).is_empty());
        for expected in [vec![sensitive], vec![]] {
            let bytes = fixture
                .dispatch(Mode::Returning, SET_CONTENT_SETTING, &toggle)
                .unwrap();
            let reply = SetContentSettingResponse::decode(bytes.as_slice()).unwrap();
            assert_eq!(reply.settings.unwrap().scopes, expected);
            assert!(matches!(
                reply.updates.as_slice(),
                [Update {
                    change: Some(update::Change::ContentSettingsChanged(_))
                }]
            ));
            assert_eq!(read(&fixture), expected);
            assert!(read(&other).is_empty());
        }
    }

    #[test]
    fn content_settings_reject_invalid_requests_without_mutation() {
        use accountservice::{GET_CONTENT_SETTINGS, SET_CONTENT_SETTING};
        let fixture = active_fixture();
        let sensitive = ContentScope::Sensitive as i32;
        for scopes in [
            vec![],
            vec![0],
            vec![77],
            vec![sensitive, sensitive],
            vec![sensitive, 77],
        ] {
            let bytes = SetContentSettingRequest { scopes }.encode_to_vec();
            assert!(fixture
                .dispatch(Mode::Returning, SET_CONTENT_SETTING, &bytes)
                .is_none());
        }
        for method in [GET_CONTENT_SETTINGS, SET_CONTENT_SETTING] {
            assert!(fixture.dispatch(Mode::Returning, method, &[0xff]).is_none());
        }
        assert!(fixture.0.lock().unwrap().content.scopes.is_empty());
    }

    fn resume(fixture: &Authority, req: &ResumeEnrollmentRequest) -> DeviceEnrollment {
        let HandlerOutcome::Payload(body) = fixture.reply(
            Mode::Bootstrap,
            authservice::RESUME_ENROLLMENT,
            &req.encode_to_vec(),
        ) else {
            panic!("expected protected enrollment delivery")
        };
        ResumeEnrollmentResponse::decode(body.as_slice())
            .unwrap()
            .enrollment
            .unwrap()
    }

    fn assert_resume_denied(fixture: &Authority, mode: Mode, bytes: &[u8]) {
        assert!(matches!(
            fixture.reply(mode, authservice::RESUME_ENROLLMENT, bytes),
            HandlerOutcome::Error { code: ErrorCode::Unauthenticated, message }
                if message == "enrollment request rejected"
        ));
    }

    #[test]
    fn resume_recovers_lost_delivery_without_activating_or_replacing_the_key() {
        let fixture = Authority::default();
        let (req, original) = stage(&fixture);
        // Only the test oracle keeps the lost SignIn result.
        let recovered = resume(&fixture, &req);
        assert_eq!(recovered.state, DeviceEnrollmentState::Staged as i32);
        assert!(recovered == original && resume(&fixture, &req) == original);
        let ctx = returning_context(&recovered);
        assert!(fixture.lookup(&ctx).is_err());
        let ack = activation(&req, &recovered);
        activate(&fixture, &ack).unwrap();
        let key = fixture.lookup(&ctx).unwrap();
        assert!(key.expose().as_slice() == original.authorization_key.as_ref());
    }

    #[test]
    fn resume_and_activation_require_the_exact_operation_and_capability_even_after_activation() {
        let fixture = Authority::default();
        let (req, mut expected) = stage(&fixture);
        let ack = activation(&req, &expected);
        let mut wrong = req.resume_secret.to_vec();
        wrong[31] ^= 1;
        let invalid = [
            ResumeEnrollmentRequest {
                operation_id: expected.session_id.clone(),
                ..req.clone()
            },
            ResumeEnrollmentRequest {
                resume_secret: wrong.into(),
                ..req.clone()
            },
            ResumeEnrollmentRequest {
                resume_secret: req.resume_secret.slice(..31),
                ..req.clone()
            },
        ];
        assert_resume_denied(&Authority::default(), Mode::Bootstrap, &req.encode_to_vec());
        for state in [DeviceEnrollmentState::Staged, DeviceEnrollmentState::Active] {
            if state == DeviceEnrollmentState::Active {
                activate(&fixture, &ack).unwrap();
                fixture.expect_disposition_probe();
            }
            expected.state = state as i32;
            for bad in &invalid {
                assert_resume_denied(&fixture, Mode::Bootstrap, &bad.encode_to_vec());
                assert!(activate(&fixture, &activation(bad, &expected)).is_none());
            }
            assert_resume_denied(&fixture, Mode::Bootstrap, &[0xff]);
            assert_resume_denied(&fixture, Mode::Returning, &req.encode_to_vec());
            let mut mismatch = ack.clone();
            mismatch.enrollment_epoch += 1;
            assert!(activate(&fixture, &mismatch).is_none());
            assert!(resume(&fixture, &req) == expected);
            assert!(!fixture.active());
            assert!(fixture
                .dispatch(Mode::Bootstrap, accountservice::GET_SESSIONS, &[])
                .is_none());
        }
        activate(&fixture, &ack).unwrap();
        assert!(fixture.active());
    }

    #[test]
    fn expired_enrollment_cannot_be_resumed_or_reactivated() {
        let fixture = Authority::default();
        let (req, e) = stage(&fixture);
        let ack = activation(&req, &e);
        activate(&fixture, &ack).unwrap();
        {
            let mut state = fixture.0.lock().unwrap();
            let (_, candidate) = state.candidate.as_mut().unwrap();
            candidate.expires_at = Some(Default::default());
        }
        assert_resume_denied(&fixture, Mode::Bootstrap, &req.encode_to_vec());
        assert!(activate(&fixture, &ack).is_none());
        assert!(fixture.lookup(&returning_context(&e)).is_err());
    }

    fn returning_context(e: &DeviceEnrollment) -> Context {
        Context {
            mode: Mode::Returning,
            carrier: secure_channel::Carrier::Tcp,
            server_key_id: 7,
            scope: b"tinkle-mobile-fixture".to_vec(),
            handle: e.handle.as_ref().try_into().unwrap(),
            epoch: e.enrollment_epoch,
        }
    }

    fn verify_devices(b: Authority, a: Authority, same: bool) {
        assert!(!b.independent_active_device(&a));
        for (own, other) in [(&b, &a), (&a, &b)] {
            assert_eq!(challenge(own, other.1.phone).is_some(), same);
            let (req, e) = stage(own);
            assert_eq!(e.user_id, own.account());
            assert!(e.session_id != other.1.session);
            let ctx = returning_context(&e);
            assert!(own.lookup(&ctx).is_err());
            let ack = activation(&req, &e);
            assert!(activate(other, &ack).is_none());
            assert!(activate(own, &ack).is_some());
            assert!(own.lookup(&ctx).is_ok());
            assert!(other.lookup(&ctx).is_err());
            assert!(own
                .lookup(&Context {
                    epoch: ctx.epoch + 1,
                    ..ctx
                })
                .is_err());
        }
        assert_eq!(b.independent_active_device(&a), same);
        assert!(!b.independent_active_device(&b));
    }

    #[test]
    fn stale_draft_cas_does_not_replace_text_or_advance_read() {
        let fixture = active_fixture();
        let save = |revision, text: &str| {
            fixture.dispatch(
                Mode::Returning,
                messagesservice::SET_DRAFT,
                &SetDraftRequest {
                    target: peer(),
                    expected_dialog_id: Some(907),
                    expected_draft_revision: Some(revision),
                    draft: Some(DraftMessage {
                        message: text.into(),
                        ..Default::default()
                    }),
                }
                .encode_to_vec(),
            )
        };
        assert!(save(0, "first").is_some());
        assert!(save(1, "second").is_some());
        assert!(save(1, "stale").is_none());
        let state = fixture.0.lock().unwrap();
        assert_eq!((state.draft_revision, state.read_id), (2, 0));
        assert_eq!(state.draft.as_ref().unwrap().message, "second");
    }

    #[test]
    fn phone_change_requires_returning_admission_and_a_matching_single_use_challenge() {
        let fixture = active_fixture();
        let request = SendChangePhoneCodeRequest {
            phone_number: NEW_PHONE.into(),
            lang_code: "en".into(),
        }
        .encode_to_vec();
        let send = |mode| fixture.dispatch(mode, accountservice::SEND_CHANGE_PHONE_CODE, &request);
        assert!(send(Mode::Bootstrap).is_none());
        let bytes = send(Mode::Returning).unwrap();
        let id = SendChangePhoneCodeResponse::decode(bytes.as_slice())
            .unwrap()
            .verification_id;
        let change = |phone: &str, code: &str, verification: &str| {
            fixture.dispatch(
                Mode::Returning,
                accountservice::CHANGE_PHONE_NUMBER,
                &ChangePhoneNumberRequest {
                    phone_number: phone.into(),
                    code: code.into(),
                    verification_id: verification.into(),
                }
                .encode_to_vec(),
            )
        };
        assert!(change(PHONE, "654321", &id).is_none());
        assert!(change(NEW_PHONE, "123456", &id).is_none());
        assert!(change(NEW_PHONE, "654321", "").is_none());
        assert!(!fixture.0.lock().unwrap().phone_changed);
        assert!(change(NEW_PHONE, "654321", &id).is_some());
        assert!(change(NEW_PHONE, "654321", &id).is_none());
        assert!(fixture.0.lock().unwrap().phone_changed);
    }

    #[test]
    fn restore_probe_does_not_authorize_a_bootstrap_account_read() {
        let fixture = active_fixture();
        fixture.expect_disposition_probe();
        assert!(!fixture.active());
        for method in [
            accountservice::GET_SESSIONS,
            messagesservice::GET_DIALOGS,
            authservice::SEND_CODE,
            authservice::GET_ENROLLMENT_DISPOSITION, // missing reference
        ] {
            assert!(fixture.dispatch(Mode::Bootstrap, method, &[]).is_none());
        }
        assert!(!fixture.active());
    }

    #[test]
    fn retirement_tombstone_answers_only_the_exact_bootstrap_reference() {
        let fixture = Authority::default();
        let (req, enrollment) = stage(&fixture);
        let ack = activation(&req, &enrollment);
        let reference = enrollment_reference(&enrollment);
        let context = returning_context(&enrollment);
        let probe = |mode, reference| {
            fixture.dispatch(
                mode,
                authservice::GET_ENROLLMENT_DISPOSITION,
                &GetEnrollmentDispositionRequest { reference }.encode_to_vec(),
            )
        };
        assert!(!fixture.retire_current());
        activate(&fixture, &ack).unwrap();
        assert!(fixture.lookup(&context).is_ok());
        assert!(probe(Mode::Bootstrap, Some(reference.clone())).is_none());
        assert!(fixture.retire_current());
        assert_resume_denied(&fixture, Mode::Bootstrap, &req.encode_to_vec());
        assert!(activate(&fixture, &ack).is_none());
        assert!(!fixture.retire_current());
        assert!(fixture.lookup(&context).is_err());
        assert!(probe(Mode::Returning, Some(reference.clone())).is_none());
        assert!(probe(Mode::Bootstrap, None).is_none());
        let mut wrong_handle = context.handle;
        wrong_handle[7] ^= 1;
        for mismatch in [
            DeviceEnrollmentReference {
                session_id: "other".into(),
                ..reference.clone()
            },
            DeviceEnrollmentReference {
                handle: wrong_handle.to_vec().into(),
                ..reference.clone()
            },
            DeviceEnrollmentReference {
                enrollment_epoch: 2,
                ..reference.clone()
            },
            DeviceEnrollmentReference {
                scope: 0,
                ..reference.clone()
            },
            DeviceEnrollmentReference {
                account_auth_epoch: 2,
                ..reference.clone()
            },
        ] {
            assert!(probe(Mode::Bootstrap, Some(mismatch)).is_none());
        }
        let reply = probe(Mode::Bootstrap, Some(reference.clone())).unwrap();
        let response = GetEnrollmentDispositionResponse::decode(reply.as_slice()).unwrap();
        assert!(response.reference == Some(reference));
        assert_eq!(
            response.disposition,
            DeviceEnrollmentDisposition::Retired as i32
        );
    }
}

impl KeyStore for Authority {
    fn lookup(&self, context: &Context) -> Result<Secret32, secure_channel::Error> {
        let s = self.0.lock().unwrap();
        let (_, e) = s
            .candidate
            .as_ref()
            .filter(|(_, e)| {
                context.mode == Mode::Returning
                    && s.active()
                    && e.handle.as_ref() == context.handle
                    && e.enrollment_epoch == context.epoch
            })
            .ok_or(secure_channel::Error::Authentication)?;
        Ok(Secret32::new(
            e.authorization_key.as_ref().try_into().unwrap(),
        ))
    }
}

fn peer() -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::UserId(PEER)),
    })
}

fn row(id: i64, sender: i64, text: &str) -> Message {
    Message {
        message_id: id,
        target: peer(),
        from_id: sender,
        message: text.into(),
        date: Some(prost_types::Timestamp {
            seconds: 1700000000 + id,
            nanos: 0,
        }),
        ..Default::default()
    }
}

impl Authority {
    #[allow(dead_code, reason = "only native-fixture retires an enrollment")]
    pub fn retire_current(&self) -> bool {
        let mut s = self.0.lock().unwrap();
        if !s.active() {
            return false;
        }
        let Some((_, enrollment)) = s.candidate.take() else {
            return false;
        };
        s.retired = Some(enrollment_reference(&enrollment));
        true
    }

    #[allow(dead_code)]
    pub fn expect_disposition_probe(&self) {
        self.0.lock().unwrap().awaiting_restore_probe = true;
    }
    #[allow(dead_code, reason = "only native-fixture configures push")]
    pub fn with_push_fixture(self, enabled: bool) -> Self {
        self.0.lock().unwrap().push_fixture = enabled;
        self
    }
    pub fn for_user(id: i64) -> Self {
        Self(
            Default::default(),
            Account {
                id,
                phone: PHONE,
                peer: PEER,
                session: "22222222-2222-4222-8222-222222222222",
            },
        )
    }
    #[allow(dead_code)]
    pub fn paired_sender() -> Self {
        Self(
            Default::default(),
            Account {
                id: PEER,
                phone: NEW_PHONE,
                peer: ME,
                session: "77777777-7777-4777-8777-777777777777",
            },
        )
    }
    #[allow(dead_code)]
    pub fn second_device() -> Self {
        let mut authority = Self::default();
        authority.1.session = "88888888-8888-4888-8888-888888888888";
        authority
    }

    /// Compare only inside the fixture. Neither the credentials nor their hashes leave it.
    #[allow(dead_code)]
    pub fn independent_active_device(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.0, &other.0) {
            return false;
        }
        let a = self.0.lock().unwrap();
        let b = other.0.lock().unwrap();
        a.active()
            && b.active()
            && a.candidate
                .as_ref()
                .zip(b.candidate.as_ref())
                .is_some_and(|((x, a), (y, b))| {
                    a.user_id == b.user_id
                        && x != y
                        && a.operation_id != b.operation_id
                        && a.session_id != b.session_id
                        && a.handle != b.handle
                        && a.authorization_key != b.authorization_key
                })
    }
    #[allow(dead_code)]
    pub fn account(&self) -> i64 {
        self.1.id
    }
    #[allow(dead_code)]
    pub fn record_outgoing(&self, message: Message) {
        self.0.lock().unwrap().sent = Some(message);
    }
    /// Select the next socket mode. A scripted restart needs Bootstrap for
    /// disposition or recovery even when the retained enrollment is ACTIVE.
    pub fn active(&self) -> bool {
        let s = self.0.lock().unwrap();
        s.active() && !s.awaiting_restore_probe
    }

    pub fn reply(&self, mode: Mode, method: &str, bytes: &[u8]) -> HandlerOutcome {
        match self.try_reply(mode, method, bytes) {
            Some(outcome) => outcome,
            None if method == authservice::RESUME_ENROLLMENT => {
                HandlerOutcome::error(ErrorCode::Unauthenticated, "enrollment request rejected")
            }
            None => {
                // Never echo untrusted request paths or payloads to the test log.
                let label = tinkle_sdk_schema::methods::ALL_METHODS
                    .iter()
                    .find(|entry| entry.0 == method)
                    .map_or("unknown", |entry| entry.0);
                eprintln!("Mobile fixture denied {label} ({mode:?})");
                HandlerOutcome::error(ErrorCode::PermissionDenied, "not a fixture operation")
            }
        }
    }

    #[cfg(test)]
    fn dispatch(&self, mode: Mode, method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        match self.try_reply(mode, method, bytes)? {
            HandlerOutcome::Payload(body) => Some(body),
            HandlerOutcome::Error { .. } => None,
        }
    }

    fn try_reply(&self, mode: Mode, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        let mut s = self.0.lock().unwrap();
        let bootstrap = mode == Mode::Bootstrap && s.retired.is_none();
        let returning = mode == Mode::Returning && s.active();
        if returning && !s.awaiting_restore_probe {
            if let Some(reply) = help_reference(method, bytes) {
                return Some(reply);
            }
        }
        let other = self.1.peer;
        let peer = || {
            Some(Target {
                kind: Some(target::Kind::UserId(other)),
            })
        };
        let history_row = || Message {
            target: peer(),
            accept_seq: Some(1),
            body_revision: Some(1),
            ..row(101, other, "Only in fixture history")
        };
        let body = match method {
            authservice::SEND_CODE if bootstrap && s.candidate.is_none() => {
                let r = SendCodeRequest::decode(bytes).ok()?;
                if r.phone_number != self.1.phone {
                    return None;
                }
                s.challenged = true;
                SendCodeResponse {
                    code_type: 1,
                    verification_id: "fixture-verification".into(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            authservice::SIGN_IN if bootstrap => {
                let r = SignInRequest::decode(bytes).ok()?;
                // These fixed challenge inputs are identical for initial delivery and retries.
                let verified = r.phone_number == self.1.phone
                    && r.code == "123456"
                    && r.verification_id == "fixture-verification";
                if s.candidate.is_some() {
                    let Some(e) = s
                        .authorized_candidate(&r.operation_id, &r.resume_secret)
                        .filter(|_| verified)
                    else {
                        return Some(HandlerOutcome::error(
                            ErrorCode::AlreadyExists,
                            "enrollment conflict",
                        ));
                    };
                    if e.state() == DeviceEnrollmentState::Active {
                        return Some(HandlerOutcome::error(
                            ErrorCode::FailedPrecondition,
                            "enrollment already active",
                        ));
                    }
                } else {
                    if !s.challenged
                        || !verified
                        || r.resume_secret.len() != 32
                        || r.resume_secret.as_ref() == [0; 32]
                        || !tinkle_sdk_schema::sync::session_id(&r.operation_id)
                    {
                        return None;
                    }
                    s.challenged = false;
                    let e = DeviceEnrollment {
                        operation_id: r.operation_id,
                        session_id: self.1.session.into(),
                        authorization_key: rand::random::<[u8; 32]>().to_vec().into(),
                        handle: rand::random::<[u8; 8]>().to_vec().into(),
                        enrollment_epoch: 1,
                        account_auth_epoch: 1,
                        user_id: self.1.id,
                        scope: DeviceKeyScope::Account as i32,
                        state: DeviceEnrollmentState::Staged as i32,
                        expires_at: Some(prost_types::Timestamp {
                            seconds: 253402300799,
                            nanos: 0,
                        }),
                    };
                    s.candidate = Some((r.resume_secret, e));
                }
                SignInResponse {
                    enrollment: Some(s.candidate.as_ref()?.1.clone()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            authservice::RESUME_ENROLLMENT if bootstrap => {
                let r = ResumeEnrollmentRequest::decode(bytes).ok()?;
                let e = s.authorized_candidate(&r.operation_id, &r.resume_secret)?;
                ResumeEnrollmentResponse {
                    enrollment: Some(e.clone()),
                }
                .encode_to_vec()
            }
            authservice::ACTIVATE_ENROLLMENT if bootstrap => {
                let r = ActivateEnrollmentRequest::decode(bytes).ok()?;
                let e = s.authorized_candidate(&r.operation_id, &r.resume_secret)?;
                if r.session_id != e.session_id
                    || r.handle != e.handle
                    || r.enrollment_epoch != e.enrollment_epoch
                    || r.scope != e.scope
                {
                    return None;
                }
                e.state = DeviceEnrollmentState::Active as i32;
                let status = DeviceEnrollmentStatus {
                    operation_id: e.operation_id.clone(),
                    session_id: e.session_id.clone(),
                    handle: e.handle.clone(),
                    enrollment_epoch: e.enrollment_epoch,
                    scope: e.scope,
                    expires_at: e.expires_at,
                    state: e.state,
                    user_id: e.user_id,
                    account_auth_epoch: e.account_auth_epoch,
                };
                // A restarted client uses separate Bootstrap sockets for resume and activation.
                s.awaiting_restore_probe = false;
                ActivateEnrollmentResponse {
                    enrollment: Some(status),
                }
                .encode_to_vec()
            }
            authservice::GET_ENROLLMENT_DISPOSITION if mode == Mode::Bootstrap => {
                let reference = GetEnrollmentDispositionRequest::decode(bytes)
                    .ok()?
                    .reference?;
                let disposition = if s.retired.as_ref() == Some(&reference) {
                    DeviceEnrollmentDisposition::Retired
                } else if s.active()
                    && s.awaiting_restore_probe
                    && enrollment_reference(&s.candidate.as_ref()?.1) == reference
                {
                    s.awaiting_restore_probe = false;
                    DeviceEnrollmentDisposition::Unknown
                } else {
                    return None;
                };
                GetEnrollmentDispositionResponse {
                    reference: Some(reference),
                    disposition: disposition as i32,
                }
                .encode_to_vec()
            }
            accountservice::GET_CONTENT_SETTINGS if returning && bytes.is_empty() => {
                GetContentSettingsResponse {
                    settings: Some(s.content.clone()),
                }
                .encode_to_vec()
            }
            accountservice::SET_CONTENT_SETTING if returning => {
                let sensitive = ContentScope::Sensitive as i32;
                let toggle = SetContentSettingRequest {
                    scopes: vec![sensitive],
                };
                if bytes != toggle.encode_to_vec() {
                    return None;
                }
                if s.content.scopes.contains(&sensitive) {
                    s.content.scopes.retain(|scope| *scope != sensitive);
                } else {
                    s.content.scopes.push(sensitive);
                }
                SetContentSettingResponse {
                    settings: Some(s.content.clone()),
                    updates: vec![Update {
                        change: Some(update::Change::ContentSettingsChanged(
                            ContentSettingsChanged {},
                        )),
                    }],
                }
                .encode_to_vec()
            }
            accountservice::GET_NOTIFICATION_SETTINGS if returning && s.push_fixture => {
                GetNotificationSettingsRequest::decode(bytes).ok()?;
                // This scenario cold-launches from notification settings, not after a send.
                s.awaiting_restore_probe = true;
                GetNotificationSettingsResponse::default().encode_to_vec()
            }
            accountservice::GET_SESSIONS if returning => {
                GetSessionsRequest::decode(bytes).ok()?;
                GetSessionsResponse {
                    sessions: vec![Session {
                        id: s.candidate.as_ref()?.1.session_id.clone(),
                        current: true,
                        ..Default::default()
                    }],
                }
                .encode_to_vec()
            }
            accountservice::SEND_CHANGE_PHONE_CODE if returning && !s.phone_changed => {
                let request = SendChangePhoneCodeRequest::decode(bytes).ok()?;
                if request.phone_number != NEW_PHONE || request.lang_code.is_empty() {
                    return None;
                }
                let id = format!("fixture-{:032x}", rand::random::<u128>());
                s.phone_challenge = Some(id.clone());
                SendChangePhoneCodeResponse {
                    verification_id: id,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            accountservice::CHANGE_PHONE_NUMBER if returning => {
                let request = ChangePhoneNumberRequest::decode(bytes).ok()?;
                if s.phone_challenge.as_deref() != Some(request.verification_id.as_str())
                    || request.phone_number != NEW_PHONE
                    || request.code != "654321"
                {
                    return None;
                }
                s.phone_challenge = None;
                s.phone_changed = true;
                ChangePhoneNumberResponse {
                    phone_number: NEW_PHONE.into(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            usersservice::GET_USER_COMPLETE if returning => {
                if GetUserCompleteRequest::decode(bytes).ok()?.user_id != self.1.id {
                    return None;
                }
                GetUserCompleteResponse {
                    id: self.1.id,
                    phone_number: Some(
                        if s.phone_changed {
                            NEW_PHONE
                        } else {
                            self.1.phone
                        }
                        .into(),
                    ),
                    name: Some("Fixture Owner".into()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messagesservice::GET_DIALOGS if returning => {
                GetDialogsRequest::decode(bytes).ok()?;
                let user = User {
                    user_type: Some(user::UserType::Data(user::UserData {
                        id: other,
                        name: Some("Loopback Peer".into()),
                        ..Default::default()
                    })),
                };
                GetDialogsResponse {
                    dialogs: vec![Dialog {
                        target: peer(),
                        top_message: s.sent.as_ref().map_or(101, |m| m.message_id),
                        draft: s.draft.clone(),
                        draft_dialog_id: Some(907),
                        draft_revision: Some(s.draft_revision),
                        read_inbox_max_id: s.read_id,
                        unread_count: i32::from(s.read_id == 0),
                        ..Default::default()
                    }],
                    users: vec![user],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            callsservice::LIST_ACTIVE_CALLS if returning && bytes.is_empty() => {
                ListActiveCallsResponse::default().encode_to_vec()
            }
            callsservice::LIST_GROUP_CALL_INVITATIONS if returning => {
                let request = ListGroupCallInvitationsRequest::decode(bytes).ok()?;
                if request.page_size != 100 || !request.page_token.is_empty() {
                    return None;
                }
                ListGroupCallInvitationsResponse {
                    revision: 1,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            botsservice::LIST_OWNED_BOTS if returning && bytes.is_empty() => {
                ListOwnedBotsResponse::default().encode_to_vec()
            }
            // Foreground display owners run independently of chat discovery.
            // Model an empty LAB account, not a denied or retired session.
            boostsservice::GET_BOOST_CONFIGURATION if returning && bytes.is_empty() => {
                GetBoostConfigurationResponse {
                    extra_shared_pins: 3,
                }
                .encode_to_vec()
            }
            paymentsservice::GET_MY_ENTITLEMENTS if returning && bytes.is_empty() => {
                GetMyEntitlementsResponse {
                    entitlements: Some(MyEntitlements {
                        environment: PaymentEnvironment::Lab as i32,
                        revision: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            boostsservice::GET_MY_BOOSTS if returning && bytes.is_empty() => GetMyBoostsResponse {
                my_boosts: Some(MyBoosts {
                    revision: 1,
                    slot: None,
                }),
            }
            .encode_to_vec(),
            paymentsservice::LIST_PAYMENTS if returning => {
                let req = ListPaymentsRequest::decode(bytes).ok()?;
                if req.limit != 100 || !req.cursor.is_empty() {
                    return None;
                }
                ListPaymentsResponse::default().encode_to_vec()
            }
            callsservice::LIST_CALL_HISTORY if returning => {
                let req = ListCallHistoryRequest::decode(bytes).ok()?;
                if req.page_size != Some(100) || req.page_token.is_some() {
                    return None;
                }
                ListCallHistoryResponse::default().encode_to_vec()
            }
            socialservice::LIST_POSTS if returning => {
                let req = ListPostsRequest::decode(bytes).ok()?;
                if req.user_id <= 0 || req.page_size != Some(100) || req.page_token.is_some() {
                    return None;
                }
                ListPostsResponse::default().encode_to_vec()
            }
            socialservice::LIST_DAILY_ARCHIVE if returning => {
                let req = ListDailyArchiveRequest::decode(bytes).ok()?;
                if req.page_size != Some(100) || req.page_token.is_some() {
                    return None;
                }
                ListDailyArchiveResponse::default().encode_to_vec()
            }
            socialservice::LIST_POST_FEED if returning => {
                let req = ListPostFeedRequest::decode(bytes).ok()?;
                if req.page_size != Some(100) || req.page_token.is_some() {
                    return None;
                }
                ListPostFeedResponse::default().encode_to_vec()
            }
            socialservice::LIST_DAILY_FEED if returning => {
                let req = ListDailyFeedRequest::decode(bytes).ok()?;
                if req.page_size != Some(100) || req.page_token.is_some() {
                    return None;
                }
                ListDailyFeedResponse::default().encode_to_vec()
            }
            stickersservice::GET_INSTALLED_PACKS if returning && bytes.is_empty() => {
                GetInstalledPacksResponse::default().encode_to_vec()
            }
            stickersservice::GET_OWNED_PACKS
                if returning
                    && bytes
                        == (GetOwnedPacksRequest {
                            limit: 50,
                            ..Default::default()
                        })
                        .encode_to_vec() =>
            {
                vec![]
            }
            stickersservice::GET_ARCHIVED_PACKS
                if returning
                    && bytes
                        == (GetArchivedPacksRequest {
                            limit: 50,
                            ..Default::default()
                        })
                        .encode_to_vec() =>
            {
                vec![]
            }
            stickersservice::GET_RECENT_STICKERS if returning && bytes.is_empty() => {
                GetRecentStickersResponse::default().encode_to_vec()
            }
            stickersservice::GET_FAVORITE_STICKERS if returning && bytes.is_empty() => {
                GetFavoriteStickersResponse::default().encode_to_vec()
            }
            tinkle_sdk_schema::methods::helpservice::GET_CONFIG if returning => {
                GetConfigRequest::decode(bytes).ok()?;
                GetConfigResponse {
                    expires: 60,
                    dc_options: vec![],
                }
                .encode_to_vec()
            }
            tinkle_sdk_schema::methods::helpservice::GET_APP_CONFIG if returning => {
                let req = GetAppConfigRequest::decode(bytes).ok()?;
                GetAppConfigResponse {
                    hash: 1,
                    config: (req.hash != Some(1)).then(AppConfigData::default),
                }
                .encode_to_vec()
            }
            messagesservice::SET_DRAFT if returning => {
                let r = SetDraftRequest::decode(bytes).ok()?;
                if r.target != peer()
                    || r.expected_dialog_id != Some(907)
                    || r.expected_draft_revision != Some(s.draft_revision)
                {
                    return None;
                }
                s.draft = r.draft;
                s.draft_revision += 1;
                SetDraftResponse::default().encode_to_vec()
            }
            messagesservice::MARK_HISTORY_READ if returning => {
                let r = MarkHistoryReadRequest::decode(bytes).ok()?;
                if r.target != peer() || r.max_id != 101 {
                    return None;
                }
                s.read_id = 101;
                MarkHistoryReadResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messagesservice::LIST_MESSAGE_CHANGES if returning => {
                let r = ListMessageChangesRequest::decode(bytes).ok()?;
                if r.target != peer() {
                    return None;
                }
                ListMessageChangesResponse {
                    last_accept_seq: r.after_accept_seq,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messagesservice::SET_TYPING if returning => {
                let r = SetTypingRequest::decode(bytes).ok()?;
                if r.target != peer() || r.thread_root_id.is_some() {
                    return None;
                }
                SetTypingResponse { success: true }.encode_to_vec()
            }
            messagesservice::GET_MESSAGES if returning => {
                let r = GetMessagesRequest::decode(bytes).ok()?;
                if r.target != peer() {
                    return None;
                }
                let messages = s
                    .sent
                    .iter()
                    .cloned()
                    .chain([history_row()])
                    .filter(|m| r.message_ids.contains(&m.message_id))
                    .collect();
                GetMessagesResponse {
                    messages,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messagesservice::GET_HISTORY if returning => {
                if GetHistoryRequest::decode(bytes).ok()?.target != peer() {
                    return None;
                }
                let messages: Vec<_> = s.sent.iter().cloned().chain([history_row()]).collect();
                GetHistoryResponse {
                    count: messages.len() as i32,
                    messages,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            messagesservice::SEND_MESSAGE if returning => {
                let r = SendMessageRequest::decode(bytes).ok()?;
                if r.target != peer() || r.message != "Loopback reply" || r.idempotency_key == 0 {
                    return None;
                }
                if let Some(original) = &s.text_request {
                    if original != bytes {
                        return None;
                    }
                } else {
                    s.text_request = Some(bytes.to_vec());
                    if r.clear_draft == Some(true)
                        && r.clear_draft_dialog_id == Some(907)
                        && r.clear_draft_revision == Some(s.draft_revision)
                    {
                        s.draft = None;
                        s.draft_revision += 1;
                    }
                    s.sent = Some(Message {
                        accept_seq: Some(2),
                        ..row(102, ME, &r.message)
                    });
                    s.awaiting_restore_probe = true;
                }
                SendMessageResponse {
                    message: s.sent.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            connectionservice::KEEP_ALIVE if returning => KeepAliveResponse {
                sequence: KeepAliveRequest::decode(bytes).ok()?.sequence,
            }
            .encode_to_vec(),
            accountservice::LOGOUT if returning => {
                *s = State::default();
                LogoutResponse { logged_out: true }.encode_to_vec()
            }
            _ => return None,
        };
        Some(HandlerOutcome::Payload(body))
    }
}

/// Shared by the encrypted peers only after active Returning admission.
pub(super) fn help_reference(method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
    Some(HandlerOutcome::Payload(match method {
        h::GET_UPDATE_INFO => {
            let source = GetUpdateInfoRequest::decode(bytes).ok()?.source;
            if !matches!(source.as_str(), "host" | "ios") {
                return None;
            }
            GetUpdateInfoResponse {
                version: "1.2.3".into(),
                url: "https://store.invalid/update".into(),
                mandatory: false,
                description: "Notes".into(),
            }
            .encode_to_vec()
        }
        h::GET_SUPPORT if bytes.is_empty() => GetSupportResponse {
            url: "https://support.invalid/help".into(),
            email: "help@example.invalid".into(),
            phone: String::new(),
        }
        .encode_to_vec(),
        h::GET_INVITE_TEXT if bytes.is_empty() => GetInviteTextResponse {
            message: "Invitation".into(),
        }
        .encode_to_vec(),
        h::GET_TERMS_OF_SERVICE_UPDATE if bytes.is_empty() => {
            GetTermsOfServiceUpdateResponse::default().encode_to_vec()
        }
        h::GET_COUNTRY_LIST => {
            let req = GetCountryListRequest::decode(bytes).ok()?;
            if req.lang_code != "en" || req.hash.is_some() {
                return None;
            }
            GetCountryListResponse {
                hash: 1,
                text_direction: "ltr".into(),
                countries: vec![Country {
                    iso2: "GB".into(),
                    name: "United Kingdom".into(),
                    phone_code: "+44".into(),
                    flag: String::new(),
                }],
            }
            .encode_to_vec()
        }
        h::GET_TIMEZONE_LIST => {
            let req = GetTimezoneListRequest::decode(bytes).ok()?;
            if req.lang_code != "en" || req.hash.is_some() {
                return None;
            }
            GetTimezoneListResponse {
                hash: 1,
                text_direction: "ltr".into(),
                timezones: vec![Timezone {
                    id: "Europe/London".into(),
                    country: "GB".into(),
                    name: "London".into(),
                }],
            }
            .encode_to_vec()
        }
        _ => return None,
    }))
}

fn enrollment_reference(enrollment: &DeviceEnrollment) -> DeviceEnrollmentReference {
    DeviceEnrollmentReference {
        session_id: enrollment.session_id.clone(),
        handle: enrollment.handle.clone(),
        enrollment_epoch: enrollment.enrollment_epoch,
        scope: enrollment.scope,
        account_auth_epoch: enrollment.account_auth_epoch,
    }
}
