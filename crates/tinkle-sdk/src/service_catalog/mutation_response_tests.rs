use super::*;
use crate::session_review_tests::mutation_response as wire;
use wire::{joined, message, scalar};

#[test]
fn read_acknowledgments_accept_only_a_single_boolean_or_omitted_false() {
    let access = message(27, message(1, scalar(2, 7)));
    let withdrawal = p::Update::decode(access.as_slice()).unwrap();
    let siblings = joined([message(2, message(999, [])), message(2, access)]);
    for method in [
        m::MARK_HISTORY_READ,
        m::READ_THREAD,
        m::READ_MENTIONS,
        m::READ_REACTIONS,
    ] {
        for ok in [vec![], scalar(1, 0), scalar(1, 1)] {
            validate(method, &joined([ok, siblings.clone()])).unwrap();
        }
        for bad in [
            joined([scalar(1, 0), scalar(1, 1)]),
            joined([scalar(1, 1), scalar(1, 0)]),
            joined([scalar(1, 1), scalar(1, 1)]),
            joined([scalar(1, 0), scalar(1, 0)]),
            scalar(1, 2),
            message(1, [1]),
            scalar(999, 1),
        ] {
            assert!(matches!(validate(method, &bad), Err(TinkleError::Codec(_))));
            let bytes = joined([bad, siblings.clone()]);
            assert!(matches!(
                validate(method, &bytes),
                Err(TinkleError::Codec(_))
            ));
            assert_eq!(
                channel_negatives(method, &bytes),
                std::slice::from_ref(&withdrawal),
                "{method}"
            );
        }
    }
}

#[test]
fn chat_receipts_reject_invalid_fields_but_recover_independent_withdrawals() {
    let access = message(27, message(1, scalar(2, 7)));
    let item = message(2, joined([scalar(1, 9), scalar(2, 1)]));
    let removal = message(3, joined([message(1, scalar(1, 7)), item]));
    let expected = [&access, &removal].map(|v| p::Update::decode(v.as_slice()).unwrap());
    let wide = (1_u64 << 32) + 1;
    let history = p::DeleteHistoryResponse {
        success: true,
        offset: 1,
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        completed: Some(false),
        processed_count: u64::MAX,
        updates: vec![],
    }
    .encode_to_vec();
    let edit = message(1, joined([scalar(1, 9), scalar(18, 3)]));
    for (method, tag, good) in [
        (m::DELETE_HISTORY, 6, history),
        (m::DELETE_MESSAGES, 2, scalar(1, 1)),
        (m::SET_MESSAGE_PIN, 2, scalar(1, 1)),
        (m::UNPIN_ALL_MESSAGES, 2, scalar(1, 1)),
        (m::SET_DRAFT, 1, vec![]),
        (m::SET_DIALOG_PIN, 1, vec![]),
        (m::MOVE_DIALOG_TO_SPACE, 1, vec![]),
        (m::EDIT_MESSAGE, 4, edit),
    ] {
        let name = format!(".tinkle.v1.{}Response", method.rsplit('/').next().unwrap());
        let updates = descriptor(&name)
            .unwrap()
            .field
            .iter()
            .find(|f| f.name() == "updates")
            .unwrap();
        assert_eq!(updates.number() as u32, tag, "{method}");
        let with_siblings = |receipt| {
            joined([
                message(tag, &access),
                receipt,
                message(tag, message(999, [])),
                message(tag, &removal),
            ])
        };
        validate(method, &good).unwrap();
        validate(method, &with_siblings(good.clone())).unwrap();
        let mut invalid = duplicates(&name, &good);
        invalid.push(joined([good, scalar(999, 1)]));
        match method {
            m::DELETE_HISTORY => invalid.extend([scalar(1, 2), scalar(2, wide), scalar(4, 2)]),
            m::DELETE_MESSAGES | m::UNPIN_ALL_MESSAGES => invalid.push(scalar(1, wide)),
            m::SET_MESSAGE_PIN => invalid.push(scalar(1, 2)),
            m::EDIT_MESSAGE => invalid.extend([
                message(1, scalar(13, wide)),
                message(1, scalar(16, 999)),
                message(1, scalar(19, 2)),
                message(1, message(7, scalar(2, wide))),
                message(3, joined([scalar(1, 7), scalar(1, 8)])),
            ]),
            // Dialog receipts have no success scalar: field one is repeated Update.
            _ => invalid.extend([scalar(1, 1), scalar(2, 1)]),
        }
        for (i, bad) in invalid.into_iter().enumerate() {
            let bytes = with_siblings(bad);
            assert!(
                matches!(validate(method, &bytes), Err(TinkleError::Codec(_))),
                "{method} case {i}"
            );
            assert_eq!(channel_negatives(method, &bytes), expected, "{method}");
        }
    }
}

#[test]
fn ordinary_selectors_preserve_only_independent_negatives() {
    let dm = message(1, scalar(1, 7));
    let room = message(1, scalar(2, 8));
    let item = message(2, joined([scalar(1, 9), scalar(2, 1)]));
    let removed = message(3, joined([dm.clone(), item.clone()]));
    let access = message(27, &room);
    let ambiguous = message(1, joined([scalar(1, 7), scalar(2, 8)]));
    let expected = [&removed, &access].map(|v| p::Update::decode(v.as_slice()).unwrap());
    for (method, tag) in [
        (m::DELETE_MESSAGES, 2),
        (m::SET_MESSAGE_PIN, 2),
        (m::UNPIN_ALL_MESSAGES, 2),
        (m::EDIT_MESSAGE, 4),
        (m::SEND_REACTION, 4),
        (m::SEND_VOTE, 4),
        (m::CLOSE_POLL, 2),
        (m::DELETE_HISTORY, 6),
    ] {
        let good = message(tag, &removed);
        let other = message(tag, &access);
        let future = message(tag, message(999, []));
        validate(method, &joined([good.clone(), future, other.clone()])).unwrap();
        for bad in [
            message(27, &ambiguous),
            message(3, joined([ambiguous.clone(), item.clone()])),
            message(27, joined([dm.clone(), room.clone()])),
            joined([access.clone(), removed.clone()]),
            message(
                2,
                message(1, message(2, joined([scalar(1, 7), scalar(2, 8)]))),
            ),
            message(
                3,
                joined([
                    dm.clone(),
                    message(2, joined([scalar(1, 9), scalar(1, 10), scalar(2, 1)])),
                ]),
            ),
        ] {
            let bytes = joined([good.clone(), message(tag, bad), other.clone()]);
            assert!(validate(method, &bytes).is_err(), "{method}");
            assert_eq!(channel_negatives(method, &bytes), expected, "{method}");
        }
    }
    let bad_edit = joined([
        message(1, []),
        message(1, []),
        message(4, removed),
        message(4, access),
    ]);
    assert!(validate(m::EDIT_MESSAGE, &bad_edit).is_err());
    assert_eq!(channel_negatives(m::EDIT_MESSAGE, &bad_edit), expected);
}

fn samples() -> Vec<(&'static str, u32, Vec<u8>)> {
    let notification = p::NotificationSetting {
        scope: 1,
        enabled: Some(true),
        preview: Some(false),
        sound: "bell".into(),
    };
    let photo = p::ProfilePhoto {
        photo_id: 9,
        user_id: 42,
        file_id: 81,
        created_at: Some(prost_types::Timestamp {
            seconds: 1_800_000_000,
            nanos: 1,
        }),
        thumbnail: Some(p::Thumbnail {
            file_id: 82,
            width: 80,
            height: 80,
        }),
        representation_revision: Some(2),
        ..Default::default()
    };
    let contact = p::Contact {
        user_id: 8,
        first_name: "Ada".into(),
        last_name: Some("L".into()),
        phone: "+12025550123".into(),
        custom_id: "one".into(),
    };
    vec![
        (
            a::UPDATE_NOTIFICATION_SETTING,
            2,
            p::UpdateNotificationSettingResponse {
                setting: Some(notification.clone()),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::RESET_NOTIFICATION_SETTINGS,
            2,
            p::ResetNotificationSettingsResponse {
                settings: (1..=3)
                    .map(|scope| p::NotificationSetting {
                        scope,
                        ..notification.clone()
                    })
                    .collect(),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::SET_PRIVACY,
            2,
            p::SetPrivacyResponse {
                setting: Some(p::PrivacySetting {
                    kind: 1,
                    allow_value: 2,
                    rules: vec![
                        p::PrivacyRule {
                            target_id: 8,
                            action: 1,
                        },
                        p::PrivacyRule {
                            target_id: 9,
                            action: 2,
                        },
                    ],
                }),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::CHANGE_PHONE_NUMBER,
            2,
            p::ChangePhoneNumberResponse {
                phone_number: "+12025550123".into(),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::SET_CONTENT_SETTING,
            2,
            p::SetContentSettingResponse {
                settings: Some(p::ContentSettings { scopes: vec![1] }),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::UPDATE_PROFILE,
            2,
            p::UpdateProfileResponse {
                profile: Some(p::Profile {
                    name: "Name".into(),
                    about: "About".into(),
                }),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::UPDATE_USERNAME,
            2,
            p::UpdateUsernameResponse {
                username: Some(p::Username {
                    username: "other".into(),
                    assigned_at: Some(prost_types::Timestamp {
                        seconds: 1_800_000_000,
                        nanos: 1,
                    }),
                }),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::SELECT_PROFILE_PHOTO,
            3,
            p::SelectProfilePhotoResponse {
                photo: Some(photo),
                gallery_revision: 13,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::DELETE_PROFILE_PHOTO,
            4,
            p::DeleteProfilePhotoResponse {
                deleted: true,
                selected_photo_id: 7,
                gallery_revision: 14,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::CONFIRM_SESSION,
            2,
            p::ConfirmSessionResponse {
                session: Some(p::Session {
                    id: "78e5c289-656b-4428-a091-2dddf6828465".into(),
                    current: false,
                    unconfirmed: false,
                    device_model: "device".into(),
                    app_build: "001".into(),
                    ..Default::default()
                }),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::REVOKE_SESSION,
            2,
            p::RevokeSessionResponse {
                revoked: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            a::REVOKE_SESSIONS,
            2,
            p::RevokeSessionsResponse {
                revoked: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::IMPORT_CONTACTS,
            3,
            p::ImportContactsResponse {
                imported_contacts: vec![
                    p::ImportedContact {
                        user_id: 8,
                        custom_id: "one".into(),
                    },
                    p::ImportedContact {
                        user_id: 0,
                        custom_id: "two".into(),
                    },
                ],
                retry_contacts: vec![contact.clone()],
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::ADD_CONTACT,
            2,
            p::AddContactResponse {
                contact: Some(contact),
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::DELETE_CONTACTS,
            4,
            p::DeleteContactsResponse {
                success: false,
                deleted_count: 1,
                failed_custom_ids: vec!["two".into(), "three".into()],
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::DELETE_BY_PHONES,
            2,
            p::DeleteByPhonesResponse {
                success: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::RESET_SAVED,
            2,
            p::ResetSavedResponse {
                success: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::BLOCK,
            2,
            p::BlockResponse {
                blocked: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
        (
            c::UNBLOCK,
            2,
            p::UnblockResponse {
                unblocked: true,
                updates: vec![],
            }
            .encode_to_vec(),
        ),
    ]
}

#[test]
fn repeated_update_budget_is_per_entry_not_per_change_tag() {
    let mut wire = p::RevokeSessionResponse {
        revoked: true,
        updates: vec![],
    }
    .encode_to_vec();
    let hint = message(
        2,
        p::Update {
            change: Some(p::update::Change::UserChanged(p::UserChanged {
                user_id: 42,
            })),
        }
        .encode_to_vec(),
    );
    for _ in 0..4096 {
        wire.extend_from_slice(&hint);
    }
    validate(a::REVOKE_SESSION, &wire).unwrap();
    wire.extend_from_slice(&hint);
    assert!(validate(a::REVOKE_SESSION, &wire).is_err());
    // Cross the descriptor validator's per-buffer limit with legal repeated hints.
    let hint = message(2, message(32, message(1, [1; 80])));
    let large = hint.repeat(4096);
    assert!(large.len() > 262144);
    validate(a::REVOKE_SESSION, &large).unwrap();
}

// Generate duplicate occurrences, not duplicate values in legal repeated fields.
fn duplicates(name: &str, bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut corruptions = Vec::new();
    let mut wire = bytes;
    while !wire.is_empty() {
        let start = bytes.len() - wire.len();
        let (tag, kind) = decode_key(&mut wire).unwrap();
        let body = if kind == WireType::LengthDelimited {
            Some(super::body(&mut wire).unwrap())
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).unwrap();
            None
        };
        let end = bytes.len() - wire.len();
        let field = if name == ".google.protobuf.Timestamp" {
            None
        } else {
            Some(
                descriptor(name)
                    .unwrap()
                    .field
                    .iter()
                    .find(|f| f.number == Some(tag as i32))
                    .unwrap(),
            )
        };
        if field.is_none_or(|f| f.label != Some(3)) {
            corruptions.push(joined([
                bytes[..end].to_vec(),
                bytes[start..end].to_vec(),
                bytes[end..].to_vec(),
            ]));
        }
        if let Some(field) = field.filter(|f| f.r#type == Some(11)) {
            for nested in duplicates(field.type_name.as_deref().unwrap(), body.unwrap()) {
                corruptions.push(joined([
                    bytes[..start].to_vec(),
                    message(tag, nested),
                    bytes[end..].to_vec(),
                ]));
            }
        }
    }
    corruptions
}

#[test]
fn all_19_replies_reject_every_sampled_singular_occurrence_without_rejecting_repeated_updates() {
    let samples = samples();
    assert_eq!(samples.len(), 19);
    let hint = message(
        13,
        joined([message(1, scalar(1, 8)), scalar(2, 1), scalar(3, 1)]),
    );
    for (method, updates, receipt) in samples {
        let name = format!(".tinkle.v1.{}Response", method.rsplit('/').next().unwrap());
        validate(method, &receipt).unwrap();
        let wire = joined([
            message(updates, &hint),
            receipt,
            message(updates, &hint),
            message(updates, [0xa2, 6, 0]),
        ]);
        validate(method, &wire).unwrap_or_else(|e| panic!("{method}: {e}"));
        // Unknown update cases are intentionally not included in descriptor mutation.
        let known = wire[..wire.len() - message(updates, [0xa2, 6, 0]).len()].to_vec();
        let corruptions = duplicates(&name, &known);
        assert!(corruptions.len() >= 3, "{method}");
        for corrupted in corruptions {
            assert!(validate(method, &corrupted).is_err(), "{method}");
        }
    }
}

#[test]
fn conflicting_nested_oneofs_bool_coercion_and_invalid_receipt_enums_are_rejected() {
    let conflicting = message(13, message(1, joined([scalar(1, 8), scalar(2, 8)])));
    let same_case = message(13, message(1, joined([scalar(1, 8), scalar(1, 8)])));
    for (method, updates, receipt) in samples() {
        for update in [&conflicting, &same_case] {
            assert!(
                validate(method, &joined([receipt.clone(), message(updates, update)])).is_err(),
                "{method}"
            );
        }
    }
    for method in [
        a::REVOKE_SESSION,
        a::REVOKE_SESSIONS,
        c::BLOCK,
        c::UNBLOCK,
        c::RESET_SAVED,
        c::DELETE_BY_PHONES,
    ] {
        assert!(validate(method, &scalar(1, 2)).is_err());
    }
    for value in [99, 0x1_0000_0001] {
        assert!(validate(
            a::UPDATE_NOTIFICATION_SETTING,
            &message(1, scalar(1, value))
        )
        .is_err());
        assert!(validate(
            a::SET_PRIVACY,
            &message(1, joined([scalar(1, 1), scalar(2, value)]))
        )
        .is_err());
        assert!(validate(a::SET_CONTENT_SETTING, &message(1, scalar(1, value))).is_err());
    }
    // Invalid hint enums still reach the domain's conservative invalidation policy.
    validate(
        a::UPDATE_NOTIFICATION_SETTING,
        &message(2, message(32, scalar(1, 99))),
    )
    .unwrap();
    assert!(validate(
        a::UPDATE_NOTIFICATION_SETTING,
        &message(2, message(32, scalar(1, 0x1_0000_0001))),
    )
    .is_err());
}
#[test]
fn group_call_track_uses_the_message_scoped_source_enum() {
    for source in [1, 2, 3, 4, 5, -1] {
        let track = tinkle_sdk_schema::proto::GroupCallTrack {
            mid: "sound".into(),
            participant_id: 7,
            source,
            presentation_id: String::new(),
        };
        assert_eq!(
            super::exact_fields(
                ".tinkle.v1.GroupCallTrack",
                &prost::Message::encode_to_vec(&track)
            )
            .is_ok(),
            (1..=4).contains(&source),
        );
    }
}
