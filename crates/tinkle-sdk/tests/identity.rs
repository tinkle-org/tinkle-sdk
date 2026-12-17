//! Encrypted single-attempt commands against a controllable Returning peer.
#[path = "support/mutation_response.rs"]
mod mutation_response;
#[allow(dead_code)]
mod support;

use prost::Message;
use std::{sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use syntra_net::tcp::HostHandle;
use tinkle_sdk::{
    Client, Enrollment, ErrorCode, IdentityOutcome, InMemoryCursorStore, OwnerPhotoReceipt,
    ProfilePatch, TrustSource, UsernameCheck,
};
use tinkle_sdk_schema::{
    methods::{accountservice as rpc, connectionservice::KEEP_ALIVE},
    proto as p,
};
use tokio::{
    net::TcpListener,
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

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;
fn payload(m: impl Message) -> Outcome {
    Outcome::Payload(m.encode_to_vec())
}

fn source() -> TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: p::DeviceKeyScope::Account as i32,
        state: p::DeviceEnrollmentState::Active as i32,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

async fn fixture() -> (Client, HostHandle, Calls) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        source(),
        InMemoryCursorStore::new(),
    );
    client.set_principal_user_id(42).await;
    let mut security = support::server_security();
    security.mode = Mode::Returning;
    security.store = Some(Arc::new(Keys));
    let (tx, calls) = mpsc::channel(4);
    let (connected, host) = tokio::join!(client.connect(), async {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        rpc::GET_SESSIONS => Outcome::Payload(vec![]),
                        KEEP_ALIVE => payload(p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }),
                        _ => {
                            let (reply, rx) = oneshot::channel();
                            assert!(tx.send((req, reply)).await.is_ok());
                            rx.await.unwrap_or(Outcome::Payload(vec![]))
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
            },
        )
        .await
        .unwrap()
    });
    connected.unwrap();
    (client, host, calls)
}

async fn respond(calls: &mut Calls, method: &str, expected: impl Message, outcome: Outcome) {
    let (req, reply) = calls.recv().await.unwrap();
    assert_eq!(req.method, method);
    // A failing assertion must not dump phone credentials.
    assert!(req.payload == expected.encode_to_vec());
    assert!(reply.send(outcome).is_ok());
}

fn refusal(code: ErrorCode) -> Outcome {
    Outcome::Error(RpcError {
        code: code as i32,
        message: "private diagnostic".into(),
    })
}

#[tokio::test]
async fn invalid_inputs_and_foreign_owners_never_dispatch() {
    timeout(Duration::from_secs(5), async {
        let (client, host, calls) = fixture().await;
        let account = client.account();
        for name in [
            "",
            "abcd",
            "bad-name",
            "useré",
            "9user",
            "_user",
            "a__bc",
            &"a".repeat(33),
        ] {
            assert_eq!(
                account.check_username(42, name.into()).await.unwrap(),
                UsernameCheck {
                    valid: false,
                    available: false
                }
            );
            assert!(account.change_username(42, name.into()).await.is_err());
        }
        for (name, about) in [
            (Some("  ".into()), None),
            (Some("a\0b".into()), None),
            (Some("界".repeat(101)), None),
            (None, Some("界".repeat(501))),
            (None, Some("bad\0".into())),
        ] {
            assert!(account
                .patch_profile(42, ProfilePatch { name, about })
                .await
                .is_err());
        }
        for (phone, language) in [
            ("15555550123", "en"),
            ("+05555550123", "en"),
            ("+1234567890123456", "en"),
            ("+12345a67", "en"),
            (PHONE, ""),
            (PHONE, "en\nUS"),
        ] {
            assert!(account
                .begin_phone_change(42, phone.into(), language.into())
                .await
                .is_err());
        }
        assert!(account.check_username(43, "valid".into()).await.is_err());
        assert!(account.change_username(43, "valid".into()).await.is_err());
        assert!(account
            .patch_profile(
                43,
                ProfilePatch {
                    name: Some("Name".into()),
                    about: None
                }
            )
            .await
            .is_err());
        assert!(account
            .begin_phone_change(43, PHONE.into(), "en".into())
            .await
            .is_err());
        for (owner, id, revision) in [(43, 9, 1), (42, -1, 1), (42, 9, 0)] {
            assert!(account
                .select_owner_photo(owner, id, revision)
                .await
                .is_err());
            assert!(account
                .delete_owner_photo(owner, id, revision)
                .await
                .is_err());
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn username_assignment_and_photo_selection_confirm_without_update_hints() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        let name = "sky_7";
        let (assignment, ()) = tokio::join!(
            account.change_username(42, name.into()),
            respond(
                &mut calls,
                rpc::UPDATE_USERNAME,
                p::UpdateUsernameRequest {
                    username: name.into()
                },
                payload(p::UpdateUsernameResponse {
                    username: Some(p::Username {
                        username: name.into(),
                        assigned_at: Some(prost_types::Timestamp {
                            seconds: 1_800_000_000,
                            nanos: 0
                        }),
                    }),
                    updates: vec![],
                })
            )
        );
        assert_eq!(assignment.unwrap(), IdentityOutcome::Confirmed);
        let (selection, ()) = tokio::join!(
            account.select_owner_photo(42, 9, 12),
            respond(
                &mut calls,
                rpc::SELECT_PROFILE_PHOTO,
                p::SelectProfilePhotoRequest {
                    photo_id: 9,
                    expected_revision: 12
                },
                payload(p::SelectProfilePhotoResponse {
                    photo: Some(p::ProfilePhoto {
                        user_id: 42,
                        photo_id: 9,
                        file_id: 81,
                        ..Default::default()
                    }),
                    gallery_revision: 17,
                    updates: vec![],
                })
            )
        );
        assert_eq!(
            selection.unwrap(),
            OwnerPhotoReceipt::Confirmed {
                gallery_revision: 17,
                selected_photo_id: 9
            }
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn username_check_is_not_assignment_and_refusals_are_redacted() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        let name = "A_b2".repeat(8);
        for (outcome, expected) in [
            (
                payload(p::ValidateUsernameResponse {
                    valid: true,
                    available: true,
                    reason: String::new(),
                }),
                Some(UsernameCheck {
                    valid: true,
                    available: true,
                }),
            ),
            (
                payload(p::ValidateUsernameResponse {
                    valid: false,
                    available: false,
                    reason: "reserved".into(),
                }),
                Some(UsernameCheck {
                    valid: false,
                    available: false,
                }),
            ),
            (
                payload(p::ValidateUsernameResponse {
                    valid: false,
                    available: true,
                    reason: String::new(),
                }),
                None,
            ),
            (
                payload(p::ValidateUsernameResponse {
                    valid: true,
                    available: true,
                    reason: "private diagnostic".into(),
                }),
                None,
            ),
            (Outcome::Payload(vec![8, 0, 8, 1, 16, 1]), None),
            (Outcome::Payload(vec![8, 2, 16, 1]), None),
        ] {
            let (result, ()) = tokio::join!(
                account.check_username(42, name.clone()),
                respond(
                    &mut calls,
                    rpc::VALIDATE_USERNAME,
                    p::ValidateUsernameRequest {
                        username: name.clone()
                    },
                    outcome
                )
            );
            assert_eq!(result.ok(), expected);
        }
        for (assigned, expected) in [
            (None, IdentityOutcome::Unconfirmed),
            (Some("other".into()), IdentityOutcome::Unconfirmed),
            (Some(name.to_ascii_lowercase()), IdentityOutcome::Confirmed),
            (Some(name.clone()), IdentityOutcome::Confirmed),
        ] {
            let (result, ()) = tokio::join!(
                account.change_username(42, name.clone()),
                respond(
                    &mut calls,
                    rpc::UPDATE_USERNAME,
                    p::UpdateUsernameRequest {
                        username: name.clone()
                    },
                    payload(p::UpdateUsernameResponse {
                        username: assigned.map(|username| p::Username {
                            username,
                            assigned_at: None
                        }),
                        ..Default::default()
                    })
                )
            );
            assert_eq!(result.unwrap(), expected);
        }
        for code in [ErrorCode::AlreadyExists, ErrorCode::PermissionDenied] {
            let (result, ()) = tokio::join!(
                account.change_username(42, name.clone()),
                respond(
                    &mut calls,
                    rpc::UPDATE_USERNAME,
                    p::UpdateUsernameRequest {
                        username: name.clone()
                    },
                    refusal(code)
                )
            );
            let error = result.unwrap_err();
            assert_eq!(error.code(), code);
            assert!(!format!("{error:?}").contains("private diagnostic"));
        }
        assert!(account.check_username(42, name).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn profile_matches_all_present_fields_and_never_replays_uncertain_edits() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        let name = "界".repeat(100);
        let about = "é".repeat(500);
        let response = |name: &str, about: &str| {
            payload(p::UpdateProfileResponse {
                profile: Some(p::Profile {
                    name: name.into(),
                    about: about.into(),
                }),
                updates: vec![p::Update {
                    change: Some(p::update::Change::UserChanged(p::UserChanged {
                        user_id: 42,
                    })),
                }],
            })
        };
        for (outcome, expected) in [
            (response(&name, &about), IdentityOutcome::Confirmed),
            (response("other", &about), IdentityOutcome::Unconfirmed),
            (response(&name, ""), IdentityOutcome::Unconfirmed),
            (
                payload(p::UpdateProfileResponse::default()),
                IdentityOutcome::Unconfirmed,
            ),
            (refusal(ErrorCode::Cancelled), IdentityOutcome::Unconfirmed),
            (
                refusal(ErrorCode::Unavailable),
                IdentityOutcome::Unconfirmed,
            ),
        ] {
            let (result, ()) = tokio::join!(
                account.patch_profile(
                    42,
                    ProfilePatch {
                        name: Some(name.clone()),
                        about: Some(about.clone())
                    }
                ),
                respond(
                    &mut calls,
                    rpc::UPDATE_PROFILE,
                    p::UpdateProfileRequest {
                        name: Some(name.clone()),
                        about: Some(about.clone())
                    },
                    outcome
                )
            );
            assert_eq!(result.unwrap(), expected);
        }
        let edit = || {
            account.patch_profile(
                42,
                ProfilePatch {
                    name: Some(name.clone()),
                    about: None,
                },
            )
        };
        let (req, reply) = tokio::select! {
            _ = edit() => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(req.method, rpc::UPDATE_PROFILE);
        assert_eq!(
            p::UpdateProfileRequest::decode(req.payload.as_slice())
                .unwrap()
                .about,
            None
        );
        assert!(reply.send(response(&name, "preserved")).is_ok());
        let (result, ()) = tokio::join!(
            edit(),
            respond(
                &mut calls,
                rpc::UPDATE_PROFILE,
                p::UpdateProfileRequest {
                    name: Some(name.clone()),
                    about: None
                },
                response(&name, "preserved")
            )
        );
        assert_eq!(result.unwrap(), IdentityOutcome::Confirmed);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_clear_taken_name_and_conditional_gallery_receipts() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        tokio::join!(
            async {
                assert!(account
                    .patch_profile(42, ProfilePatch::default())
                    .await
                    .is_err());
                assert!(account.change_username(42, String::new()).await.is_err());
                assert!(account.select_owner_photo(43, 9, 1).await.is_err());
                assert!(account.delete_owner_photo(42, 9, 0).await.is_err());
                assert_eq!(
                    account
                        .patch_profile(
                            42,
                            ProfilePatch {
                                name: None,
                                about: Some(String::new())
                            }
                        )
                        .await
                        .unwrap(),
                    IdentityOutcome::Confirmed
                );
                assert_eq!(
                    account.check_username(42, "taken".into()).await.unwrap(),
                    UsernameCheck {
                        valid: true,
                        available: false
                    }
                );
                assert_eq!(
                    account.change_username(42, "other".into()).await.unwrap(),
                    IdentityOutcome::Unconfirmed
                );
                assert_eq!(
                    account.select_owner_photo(42, 9, 12).await.unwrap(),
                    OwnerPhotoReceipt::Unconfirmed
                );
                assert_eq!(
                    account.delete_owner_photo(42, 9, 13).await.unwrap(),
                    OwnerPhotoReceipt::Confirmed {
                        gallery_revision: 14,
                        selected_photo_id: 0
                    }
                );
            },
            async {
                respond(
                    &mut calls,
                    rpc::UPDATE_PROFILE,
                    p::UpdateProfileRequest {
                        name: None,
                        about: Some(String::new()),
                    },
                    payload(p::UpdateProfileResponse {
                        profile: Some(p::Profile {
                            name: "Existing".into(),
                            about: String::new(),
                        }),
                        ..Default::default()
                    }),
                )
                .await;
                respond(
                    &mut calls,
                    rpc::VALIDATE_USERNAME,
                    p::ValidateUsernameRequest {
                        username: "taken".into(),
                    },
                    payload(p::ValidateUsernameResponse {
                        valid: true,
                        available: false,
                        ..Default::default()
                    }),
                )
                .await;
                respond(
                    &mut calls,
                    rpc::UPDATE_USERNAME,
                    p::UpdateUsernameRequest {
                        username: "other".into(),
                    },
                    Outcome::Payload(vec![0xff]),
                )
                .await;
                respond(
                    &mut calls,
                    rpc::SELECT_PROFILE_PHOTO,
                    p::SelectProfilePhotoRequest {
                        photo_id: 9,
                        expected_revision: 12,
                    },
                    payload(p::SelectProfilePhotoResponse {
                        photo: Some(p::ProfilePhoto {
                            user_id: 43,
                            photo_id: 9,
                            file_id: 8,
                            ..Default::default()
                        }),
                        gallery_revision: 13,
                        ..Default::default()
                    }),
                )
                .await;
                respond(
                    &mut calls,
                    rpc::DELETE_PROFILE_PHOTO,
                    p::DeleteProfilePhotoRequest {
                        photo_id: 9,
                        expected_revision: 13,
                    },
                    payload(p::DeleteProfilePhotoResponse {
                        deleted: true,
                        selected_photo_id: 0,
                        gallery_revision: 14,
                        ..Default::default()
                    }),
                )
                .await;
            }
        );
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn gallery_receipts_preserve_requested_cas_and_accept_noncontiguous_revisions() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        let hint = p::Update {
            change: Some(p::update::Change::ProfilePhotosChanged(
                p::ProfilePhotosChanged { user_id: 42 },
            )),
        };
        for (expected_revision, gallery_revision, photo_id, confirmed) in [
            (12, 12, 9, true),
            (12, 13, 9, true),
            (12, 11, 9, false),
            (12, 14, 9, true),
            (12, u64::MAX, 9, true),
            (12, 13, 10, false),
            (u64::MAX, u64::MAX, 9, true),
            (u64::MAX, 0, 9, false),
        ] {
            let reply = p::SelectProfilePhotoResponse {
                photo: Some(p::ProfilePhoto {
                    user_id: 42,
                    photo_id,
                    file_id: 8,
                    ..Default::default()
                }),
                gallery_revision,
                updates: vec![hint.clone(), hint.clone()],
            };
            let (result, ()) = tokio::join!(
                account.select_owner_photo(42, 9, expected_revision),
                respond(
                    &mut calls,
                    rpc::SELECT_PROFILE_PHOTO,
                    p::SelectProfilePhotoRequest {
                        photo_id: 9,
                        expected_revision
                    },
                    payload(reply)
                )
            );
            assert_eq!(
                result.unwrap(),
                if confirmed {
                    OwnerPhotoReceipt::Confirmed {
                        gallery_revision,
                        selected_photo_id: 9,
                    }
                } else {
                    OwnerPhotoReceipt::Unconfirmed
                }
            );
        }
        let request = p::DeleteProfilePhotoRequest {
            photo_id: 9,
            expected_revision: 12,
        };
        for (deleted, selected_photo_id, gallery_revision, confirmed) in [
            (true, 7, 13, true),
            (true, 9, 13, false),
            (true, -1, 13, false),
            (false, 0, 13, false),
            (true, 0, 12, false),
            (true, 0, 14, true),
            (true, 7, u64::MAX, true),
        ] {
            let reply = p::DeleteProfilePhotoResponse {
                deleted,
                selected_photo_id,
                gallery_revision,
                updates: vec![hint.clone()],
            };
            let (result, ()) = tokio::join!(
                account.delete_owner_photo(42, 9, 12),
                respond(
                    &mut calls,
                    rpc::DELETE_PROFILE_PHOTO,
                    request,
                    payload(reply)
                )
            );
            assert_eq!(
                result.unwrap(),
                if confirmed {
                    OwnerPhotoReceipt::Confirmed {
                        gallery_revision,
                        selected_photo_id,
                    }
                } else {
                    OwnerPhotoReceipt::Unconfirmed
                }
            );
        }
        let (result, ()) = tokio::join!(
            account.delete_owner_photo(42, 9, 12),
            respond(
                &mut calls,
                rpc::DELETE_PROFILE_PHOTO,
                request,
                refusal(ErrorCode::Aborted)
            )
        );
        assert_eq!(result.unwrap_err().code(), ErrorCode::Aborted);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interrupted_gallery_commands_are_not_reissued() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        let reply = tokio::select! {
            _ = account.select_owner_photo(42, 9, 12) => panic!("selection completed before reply"),
            call = calls.recv() => {
                let (req, reply) = call.unwrap();
                assert_eq!(req.method, rpc::SELECT_PROFILE_PHOTO);
                reply
            }
        };
        drop(reply);
        let (result, ()) = tokio::join!(
            account.delete_owner_photo(42, 9, 13),
            respond(
                &mut calls,
                rpc::DELETE_PROFILE_PHOTO,
                p::DeleteProfilePhotoRequest {
                    photo_id: 9,
                    expected_revision: 13
                },
                Outcome::Error(RpcError {
                    code: ErrorCode::DeadlineExceeded as i32,
                    message: String::new()
                })
            )
        );
        assert_eq!(result.unwrap(), OwnerPhotoReceipt::Unconfirmed);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

const PHONE: &str = "+15555550123";
fn send_request() -> p::SendChangePhoneCodeRequest {
    p::SendChangePhoneCodeRequest {
        phone_number: PHONE.into(),
        lang_code: "en".into(),
    }
}

fn submission(id: &str) -> p::ChangePhoneNumberRequest {
    p::ChangePhoneNumberRequest {
        phone_number: PHONE.into(),
        code: "123456".into(),
        verification_id: id.into(),
    }
}

#[tokio::test]
async fn malformed_expired_and_denied_challenges_never_yield_a_capability() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        #[allow(deprecated)]
        let sent = |id: &str, alias: &str, expires_at| p::SendChangePhoneCodeResponse {
            verification_id: id.into(),
            request_id: alias.into(),
            expires_at,
        };
        let mut duplicate = sent("first", "", None).encode_to_vec();
        duplicate.extend(sent("second", "", None).encode_to_vec());
        for outcome in [
            payload(sent("", "alias", None)),
            payload(sent("first", "different", None)),
            payload(sent("\t", "", None)),
            payload(sent(&"x".repeat(257), "", None)),
            payload(sent(
                "expired",
                "",
                Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
            )),
            payload(sent(
                "bad time",
                "",
                Some(prost_types::Timestamp {
                    seconds: 4_102_444_800,
                    nanos: 1_000_000_000,
                }),
            )),
            Outcome::Payload(duplicate),
            refusal(ErrorCode::AlreadyExists),
        ] {
            let (result, ()) = tokio::join!(
                account.begin_phone_change(42, PHONE.into(), "en".into()),
                respond(
                    &mut calls,
                    rpc::SEND_CHANGE_PHONE_CODE,
                    send_request(),
                    outcome
                )
            );
            let Some(error) = result.err() else {
                panic!("challenge was accepted")
            };
            assert!(!format!("{error:?}").contains("private diagnostic"));
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn late_challenge_cannot_replace_newer_flow_or_interrupt_submission() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        // Finish connection initialization before holding a concurrent request.
        account.get_sessions().await.unwrap();
        let begin = || account.begin_phone_change(42, PHONE.into(), "en".into());
        let mut old = Box::pin(begin());
        let (req, reply) = tokio::select! {
            _ = &mut old => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(req.method, rpc::SEND_CHANGE_PHONE_CODE);
        let current = challenge(&client, &mut calls, "opaque+/=").await;
        assert!(reply
            .send(payload(p::SendChangePhoneCodeResponse {
                verification_id: "first".into(),
                ..Default::default()
            }))
            .is_ok());
        assert!(old.await.is_err());
        for code in ["", "1234x", &"1".repeat(33)] {
            assert!(current.submit_code(code.into()).await.is_err());
        }
        let mut submit = Box::pin(current.submit_code("123456".into()));
        let (req, reply) = tokio::select! {
            _ = &mut submit => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(req.method, rpc::CHANGE_PHONE_NUMBER);
        assert!(req.payload == submission("opaque+/=").encode_to_vec());
        assert!(current.submit_code("123456".into()).await.is_err());
        assert!(begin().await.is_err());
        assert!(reply.send(refusal(ErrorCode::DeadlineExceeded)).is_ok());
        assert_eq!(submit.await.unwrap(), IdentityOutcome::Unconfirmed);
        assert!(current.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn denial_fences_a_matching_phone_reply_on_the_same_socket() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let pending = challenge(&client, &mut calls, "held").await;
        let mut submit = Box::pin(pending.submit_code("123456".into()));
        let (request, late) = tokio::select! {
            _ = &mut submit => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(request.method, rpc::CHANGE_PHONE_NUMBER);
        let account = client.account();
        let (check, ()) = tokio::join!(
            account.check_username(42, "other".into()),
            respond(
                &mut calls,
                rpc::VALIDATE_USERNAME,
                p::ValidateUsernameRequest {
                    username: "other".into()
                },
                refusal(ErrorCode::PermissionDenied)
            )
        );
        assert_eq!(check.unwrap_err().code(), ErrorCode::PermissionDenied);
        assert!(late
            .send(payload(p::ChangePhoneNumberResponse {
                phone_number: PHONE.into(),
                ..Default::default()
            }))
            .is_ok());
        assert_eq!(submit.await.unwrap(), IdentityOutcome::Unconfirmed);
        assert!(pending.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_replacement_does_not_revive_a_challenge() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let previous = challenge(&client, &mut calls, "previous").await;
        let account = client.account();
        let (request, late) = tokio::select! {
            _ = account.begin_phone_change(42, PHONE.into(), "en".into()) => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(request.method, rpc::SEND_CHANGE_PHONE_CODE);
        assert!(previous.submit_code("123456".into()).await.is_err());
        let _ = late.send(payload(p::SendChangePhoneCodeResponse {
            verification_id: "late".into(),
            ..Default::default()
        }));
        let current = challenge(&client, &mut calls, "current").await;
        let mut submit = Box::pin(current.submit_code("123456".into()));
        let (request, lost) = tokio::select! {
            _ = &mut submit => panic!("completed before reply"),
            call = calls.recv() => call.unwrap(),
        };
        assert_eq!(request.method, rpc::CHANGE_PHONE_NUMBER);
        assert!(request.payload == submission("current").encode_to_vec());
        host.close().await;
        drop(lost);
        assert_eq!(submit.await.unwrap(), IdentityOutcome::Unconfirmed);
        assert!(current.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
    }).await.unwrap();
}

#[tokio::test]
async fn same_owner_source_replacement_fences_inflight_results_and_challenge() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let challenge = challenge(&client, &mut calls, "retired").await;
        let account = client.account();
        let mut write = Box::pin(account.change_username(42, "other".into()));
        let mut check = Box::pin(account.check_username(42, "other".into()));
        let mut replies = Vec::new();
        for _ in 0..2 {
            let call = tokio::select! {
                _ = &mut write => panic!("write completed before reply"),
                _ = &mut check => panic!("check completed before reply"),
                call = calls.recv() => call.unwrap(),
            };
            replies.push(call);
        }
        client.replace_trust_source(source()).await.unwrap();
        client.set_principal_user_id(42).await;
        for (req, reply) in replies {
            let response = match req.method.as_str() {
                rpc::UPDATE_USERNAME => payload(p::UpdateUsernameResponse {
                    username: Some(p::Username {
                        username: "other".into(),
                        assigned_at: None,
                    }),
                    ..Default::default()
                }),
                rpc::VALIDATE_USERNAME => payload(p::ValidateUsernameResponse {
                    valid: true,
                    available: true,
                    ..Default::default()
                }),
                _ => panic!("unexpected operation"),
            };
            let _ = reply.send(response);
        }
        assert!(check.await.is_err());
        assert_eq!(write.await.unwrap(), IdentityOutcome::Unconfirmed);
        assert!(challenge.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

async fn challenge(
    client: &Client,
    calls: &mut Calls,
    id: &str,
) -> tinkle_sdk::PhoneChangeChallenge {
    let account = client.account();
    let (result, ()) = tokio::join!(
        account.begin_phone_change(42, PHONE.into(), "en".into()),
        respond(
            calls,
            rpc::SEND_CHANGE_PHONE_CODE,
            send_request(),
            payload(p::SendChangePhoneCodeResponse {
                verification_id: id.into(),
                ..Default::default()
            })
        )
    );
    result.unwrap()
}

#[tokio::test]
async fn only_the_requested_phone_confirms_the_change() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        for (id, returned, expected) in [
            ("one", "+15555550124", IdentityOutcome::Unconfirmed),
            ("two", PHONE, IdentityOutcome::Confirmed),
        ] {
            let pending = challenge(&client, &mut calls, id).await;
            let (result, ()) = tokio::join!(
                pending.submit_code("123456".into()),
                respond(
                    &mut calls,
                    rpc::CHANGE_PHONE_NUMBER,
                    submission(id),
                    payload(p::ChangePhoneNumberResponse {
                        phone_number: returned.into(),
                        ..Default::default()
                    })
                )
            );
            assert_eq!(result.unwrap(), expected);
            assert!(pending.submit_code("123456".into()).await.is_err());
        }
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replacement_denial_and_cancel_never_replay_a_code() {
    timeout(Duration::from_secs(5), async {
        let (client, host, mut calls) = fixture().await;
        let first = challenge(&client, &mut calls, "first").await;
        let second = challenge(&client.clone(), &mut calls, "second").await;
        assert!(first.submit_code("123456".into()).await.is_err());
        let (result, ()) = tokio::join!(
            second.submit_code("123456".into()),
            respond(
                &mut calls,
                rpc::CHANGE_PHONE_NUMBER,
                submission("second"),
                refusal(ErrorCode::InvalidArgument)
            )
        );
        let error = result.unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidArgument);
        assert!(!format!("{error:?}").contains("private diagnostic"));
        assert!(second.submit_code("123456".into()).await.is_err());
        let third = challenge(&client, &mut calls, "third").await;
        let reply = tokio::select! {
            _=third.submit_code("123456".into())=>panic!("submission completed before reply"),
            call=calls.recv()=>{
                let (req,reply)=call.unwrap();
                assert_eq!(req.method,rpc::CHANGE_PHONE_NUMBER);
                reply
            }
        };
        drop(reply);
        assert!(third.submit_code("123456".into()).await.is_err());
        let fourth = challenge(&client, &mut calls, "fourth").await;
        client.set_principal_user_id(43).await;
        client.set_principal_user_id(42).await;
        assert!(fourth.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mutation_receipts_reject_duplicate_singular_fields_before_prost_merges() {
    use mutation_response::{joined, message, scalar};
    timeout(Duration::from_secs(8), async {
        let (client, host, mut calls) = fixture().await;
        let account = client.account();
        // The final value matches intent in every case. It must not hide the first value.
        let profile = p::Profile {
            name: "Name".into(),
            about: String::new(),
        };
        for wire in [
            joined([
                message(1, profile.encode_to_vec()),
                message(1, profile.encode_to_vec()),
            ]),
            message(1, joined([message(1, b"Other"), profile.encode_to_vec()])),
            joined([
                message(1, profile.encode_to_vec()),
                message(
                    2,
                    joined([
                        p::Update {
                            change: Some(p::update::Change::UserChanged(p::UserChanged {
                                user_id: 99,
                            })),
                        }
                        .encode_to_vec(),
                        p::Update {
                            change: Some(p::update::Change::ContactsChanged(p::ContactsChanged {})),
                        }
                        .encode_to_vec(),
                    ]),
                ),
            ]),
        ] {
            let (result, ()) = tokio::join!(
                account.patch_profile(
                    42,
                    ProfilePatch {
                        name: Some("Name".into()),
                        about: None
                    }
                ),
                respond(
                    &mut calls,
                    rpc::UPDATE_PROFILE,
                    p::UpdateProfileRequest {
                        name: Some("Name".into()),
                        about: None
                    },
                    Outcome::Payload(wire)
                )
            );
            assert_eq!(result.unwrap(), IdentityOutcome::Unconfirmed);
        }
        let assigned = p::Username {
            username: "other".into(),
            assigned_at: None,
        };
        for wire in [
            joined([
                message(1, assigned.encode_to_vec()),
                message(1, assigned.encode_to_vec()),
            ]),
            message(1, joined([message(1, b"wrong"), assigned.encode_to_vec()])),
            message(
                1,
                joined([
                    assigned.encode_to_vec(),
                    message(2, joined([scalar(1, 1), scalar(1, 2)])),
                ]),
            ),
        ] {
            let (result, ()) = tokio::join!(
                account.change_username(42, "other".into()),
                respond(
                    &mut calls,
                    rpc::UPDATE_USERNAME,
                    p::UpdateUsernameRequest {
                        username: "other".into()
                    },
                    Outcome::Payload(wire)
                )
            );
            assert_eq!(result.unwrap(), IdentityOutcome::Unconfirmed);
        }
        let photo = p::ProfilePhoto {
            user_id: 42,
            photo_id: 9,
            file_id: 81,
            ..Default::default()
        };
        for wire in [
            joined([
                message(1, joined([scalar(2, 43), photo.encode_to_vec()])),
                scalar(2, 13),
            ]),
            joined([
                message(1, photo.encode_to_vec()),
                scalar(2, 11),
                scalar(2, 13),
            ]),
        ] {
            let (result, ()) = tokio::join!(
                account.select_owner_photo(42, 9, 12),
                respond(
                    &mut calls,
                    rpc::SELECT_PROFILE_PHOTO,
                    p::SelectProfilePhotoRequest {
                        photo_id: 9,
                        expected_revision: 12
                    },
                    Outcome::Payload(wire)
                )
            );
            assert_eq!(result.unwrap(), OwnerPhotoReceipt::Unconfirmed);
        }
        for wire in [
            joined([scalar(1, 0), scalar(1, 1), scalar(3, 13)]),
            joined([scalar(1, 2), scalar(3, 13)]),
            joined([scalar(1, 1), scalar(2, 9), scalar(2, 0), scalar(3, 13)]),
        ] {
            let (result, ()) = tokio::join!(
                account.delete_owner_photo(42, 9, 12),
                respond(
                    &mut calls,
                    rpc::DELETE_PROFILE_PHOTO,
                    p::DeleteProfilePhotoRequest {
                        photo_id: 9,
                        expected_revision: 12
                    },
                    Outcome::Payload(wire)
                )
            );
            assert_eq!(result.unwrap(), OwnerPhotoReceipt::Unconfirmed);
        }
        let pending = challenge(&client, &mut calls, "duplicate").await;
        let (result, ()) = tokio::join!(
            pending.submit_code("123456".into()),
            respond(
                &mut calls,
                rpc::CHANGE_PHONE_NUMBER,
                submission("duplicate"),
                Outcome::Payload(joined([message(1, b"+15555550124"), message(1, PHONE)]))
            )
        );
        assert_eq!(result.unwrap(), IdentityOutcome::Unconfirmed);
        assert!(pending.submit_code("123456".into()).await.is_err());
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    })
    .await
    .unwrap();
}
