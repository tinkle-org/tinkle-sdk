use super::*;

const UUID: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}
fn categories(scopes: Vec<i32>) -> p::Update {
    update(Change::NotificationSettingsChanged(
        p::NotificationSettingsChanged { scopes },
    ))
}

#[test]
fn typed_replies_reject_merged_settings_and_multiple_changes_per_envelope() {
    let reply = p::UpdateNotificationSettingResponse {
        setting: Some(p::NotificationSetting {
            scope: 1,
            enabled: Some(false),
            ..Default::default()
        }),
        updates: vec![categories(vec![]), categories(vec![2])],
    };
    let parse = |wire: &[u8]| {
        decode_response::<p::UpdateNotificationSettingResponse>(
            rpc::UPDATE_NOTIFICATION_SETTING,
            wire,
        )
    };
    let bytes = reply.encode_to_vec();
    assert_eq!(parse(&bytes).unwrap(), reply);
    assert!(parse(&[bytes.as_slice(), bytes.as_slice()].concat()).is_err());
    let mut merged = categories(vec![1]).encode_to_vec();
    merged.extend(categories(vec![2]).encode_to_vec());
    let mut malformed = bytes;
    malformed.extend([18, merged.len() as u8]);
    malformed.extend(merged);
    assert!(parse(&malformed).is_err());
    assert!(decode_response::<p::GetNotificationSettingsResponse>(
        rpc::GET_NOTIFICATION_SETTINGS,
        &[]
    )
    .is_ok());
}

#[test]
fn demand_only_stales_device_summaries_and_reconnect_stales_all() {
    for slot in 1..=SESSIONS {
        assert_eq!(stamp((7, 1), slot) == stamp((7, 2), slot), slot != SESSIONS);
        assert_ne!(stamp((7, 1), slot), stamp((8, 1), slot));
    }
}

#[test]
fn rejection_is_not_transport_ambiguity() {
    let denied = sanitized(TinkleError::Syntra(SyntraError::Rpc {
        code: crate::ErrorCode::PermissionDenied,
        raw_code: None,
        message: "private".into(),
    }));
    assert!(rejected_projection(&denied));
    assert!(!denied.to_string().contains("private"));
    let lost = sanitized(TinkleError::Syntra(SyntraError::Unavailable(String::new())));
    assert!(lost.is_unknown_outcome());
    assert!(!rejected_projection(&lost));
}

#[test]
fn invalidations_coalesce_without_crossing_owner_or_granting_a_session() {
    let gallery = |user_id| {
        update(Change::ProfilePhotosChanged(p::ProfilePhotosChanged {
            user_id,
        }))
    };
    let session = |id: &str| {
        update(Change::SessionChanged(p::SessionChanged {
            session_id: id.into(),
        }))
    };
    assert!(affected(1, &[gallery(2), session("not a uuid")]).is_empty());
    let changes = [
        categories(vec![2, 2]),
        categories(vec![1]),
        update(Change::PrivacyChanged(p::PrivacyChanged { kind: 4 })),
        update(Change::ContentSettingsChanged(p::ContentSettingsChanged {})),
        gallery(1),
        session(UUID),
    ];
    assert_eq!(affected(1, &changes), BTreeSet::from([4, 7, 8, 10, 11, 12]));
    for scopes in [vec![], vec![99], vec![1, 2, 3]] {
        assert_eq!(
            affected(1, &[categories(scopes)]),
            BTreeSet::from(NOTIFICATIONS)
        )
    }
    let all = affected(1, &[]);
    assert_eq!(all.len(), 12);
    assert_eq!(
        all,
        affected(
            1,
            &[update(Change::ReconciliationRequired(
                p::ReconciliationRequired {}
            ))]
        )
    );
}

#[test]
fn privacy_validates_kind_base_and_unique_non_owner_exceptions() {
    let mut row = p::PrivacySetting {
        kind: 1,
        allow_value: 2,
        rules: vec![p::PrivacyRule {
            target_id: i64::MAX,
            action: 2,
        }],
    };
    let read = |r| privacy(1, PrivacyTopic::Calls, r);
    assert_eq!(read(row.clone()).unwrap().setting(), row);
    assert!(privacy(1, PrivacyTopic::About, row.clone()).is_err());
    row.rules.push(row.rules[0]);
    assert!(read(row.clone()).is_err());
    row.rules.pop();
    row.rules[0].target_id = 1;
    assert!(read(row.clone()).is_err());
    row.rules.clear();
    row.allow_value = 0;
    assert!(read(row).is_err());
}

#[test]
fn notification_scope_and_presence_are_not_inferred() {
    let row = |scope| p::NotificationSetting {
        scope,
        enabled: None,
        preview: Some(false),
        sound: String::new(),
    };
    assert!(notifications(vec![row(1), row(2), row(3)]).is_ok());
    assert!(notifications(vec![row(1), row(1), row(3)]).is_err());
    let partial = notifications(vec![row(1)]).unwrap();
    assert_eq!(partial.len(), 3);
    assert!(partial
        .iter()
        .all(|v| v.payload.is_empty() == (v.slot != 7)));
    assert!(notifications(vec![])
        .unwrap()
        .iter()
        .all(|v| v.payload.is_empty()));
    assert!(reset_notifications(vec![row(1), row(2), row(3)]).is_err());
    let defaults = |scope| p::NotificationSetting {
        enabled: Some(true),
        preview: Some(true),
        ..row(scope)
    };
    assert!(reset_notifications(vec![defaults(1), defaults(2)]).is_err());
    assert!(reset_notifications(vec![defaults(1), defaults(2), defaults(3)]).is_ok());
    assert!(notification(row(2), NotificationCategory::Users).is_err());
    assert!(NotificationPatch::default().validate().is_err());
    assert!(!NotificationPatch {
        enabled: Some(false),
        ..Default::default()
    }
    .matches(&row(1)));
    assert!(NotificationPatch {
        preview: Some(false),
        sound: Some(String::new()),
        enabled: None
    }
    .matches(&row(1)));
}

#[test]
fn device_summaries_drop_review_and_location_fields() {
    let session = p::Session {
        id: UUID.into(),
        current: true,
        unconfirmed: true,
        ip: "secret".into(),
        region: "secret".into(),
        device_model: "phone".into(),
        ..Default::default()
    };
    assert!(DeviceRows::filtered(
        std::slice::from_ref(&session),
        "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
    )
    .is_err());
    let wire = DeviceRows::filtered(std::slice::from_ref(&session), UUID)
        .unwrap()
        .encode_to_vec();
    assert!(!wire.windows(6).any(|b| b == b"secret" || b == b"aaaaaa"));
    let list = decode::<DeviceRows>(&wire).unwrap().summaries().unwrap();
    assert_eq!(list[0].device_model, "phone");
    assert!(DeviceRows::filtered(&[session.clone(), session], UUID).is_err());
    assert!(DeviceRows::filtered(&[], UUID)
        .unwrap()
        .summaries()
        .unwrap()
        .is_empty());
}

#[test]
fn gallery_preserves_explicit_empty_and_requires_exact_selection() {
    assert!(gallery(1, 0, vec![]).is_ok());
    assert!(gallery(0, 0, vec![]).is_err());
    assert!(gallery(1, 4, vec![5]).is_err());
    assert!(gallery(1, 4, vec![4, 4]).is_err());
    assert!(gallery(1, 0, vec![1; 11]).is_err());
}
