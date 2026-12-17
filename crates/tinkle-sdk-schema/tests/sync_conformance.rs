//! Per-conversation sync conformance for the published schema.
//!
//! Conversation reconciliation uses `GetMessages` and `ListMessageChanges`,
//! not the cross-domain catch-up coordinator.
//! Covers descriptor/method inventory and prost shapes for
//! `Target`/`GetMessages*`/`ListMessageChanges*`/`TargetChangeKind`, and the
//! `sync` validation helpers.

use prost::Message as _;
use tinkle_sdk_schema::methods::ALL_METHODS;
use tinkle_sdk_schema::proto::{
    target, GetHistoryResponse, GetMessagesRequest, GetMessagesResponse, ListMessageChangesRequest,
    ListMessageChangesResponse, Message, Target, TargetChange, TargetChangeKind,
};
use tinkle_sdk_schema::sync::{
    accept_seq_decision, chunk_message_ids, fresher_body, target_from_parts, target_key_for,
    validate_changes_page, AcceptSeqDecision, PageMore, GET_HISTORY_METHOD, GET_MESSAGES_METHOD,
    LIST_MESSAGE_CHANGES_METHOD, MAX_MESSAGE_IDS_PER_REQUEST, MAX_TARGET_CHANGES_LIMIT,
};

fn ts(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

fn msg(id: i64, edit_seconds: Option<i64>, accept_seq: Option<i64>) -> Message {
    Message {
        message_id: id,
        edit_date: edit_seconds.map(ts),
        accept_seq,
        ..Default::default()
    }
}

fn change(
    message_id: i64,
    kind: TargetChangeKind,
    message: Option<Message>,
    accept_seq: i64,
) -> TargetChange {
    TargetChange {
        message_id,
        kind: kind as i32,
        message,
        accept_seq,
        ..Default::default()
    }
}

/// Explicit body-free invalidation is versioned and nonterminal, never inferred
/// from an omitted hydration or accepted on a permanent removal marker.
#[test]
fn body_invalidations_require_explicit_nonterminal_revision() {
    let valid = TargetChange {
        message_id: 1,
        kind: TargetChangeKind::Edited as i32,
        accept_seq: 1,
        message_revision: Some(2),
        body_invalidated: true,
        ..Default::default()
    };
    let response = |c| ListMessageChangesResponse {
        changes: vec![c],
        last_accept_seq: 1,
        more_available: Some(false),
    };
    assert!(validate_changes_page(0, &response(valid.clone())).is_ok());
    let mut missing = valid.clone();
    missing.message_revision = None;
    assert!(validate_changes_page(0, &response(missing)).is_err());
    for kind in [TargetChangeKind::Deleted, TargetChangeKind::Revoked] {
        let mut c = valid.clone();
        c.kind = kind as i32;
        assert!(validate_changes_page(0, &response(c)).is_err());
    }
    let mut body = valid;
    body.message = Some(msg(1, None, Some(1)));
    assert!(validate_changes_page(0, &response(body)).is_err());
}

/// Revisions rank full bodies independently of user edits; equal revisions cannot replace a copy.
#[test]
fn metadata_body_revisions_order_without_user_edit_dates() {
    let old = Message {
        body_revision: Some(3),
        ..msg(1, None, Some(1))
    };
    let new = Message {
        body_revision: Some(4),
        ..old.clone()
    };
    assert!(fresher_body(&old, &new));
    assert!(!fresher_body(&new, &old));
    let equal = Message {
        edit_date: Some(ts(999)),
        ..old.clone()
    };
    assert!(!fresher_body(&old, &equal));
    let unknown = Message {
        body_revision: None,
        edit_date: Some(ts(1)),
        ..old.clone()
    };
    assert!(fresher_body(&old, &unknown));
}

/// Metadata kinds hydrate current bodies; an event revision never overwrites a newer body revision.
#[test]
fn metadata_markers_and_filtered_processed_horizons_validate() {
    for kind in [
        TargetChangeKind::Pin,
        TargetChangeKind::Reaction,
        TargetChangeKind::Poll,
        TargetChangeKind::Ack,
    ] {
        let body = Message {
            body_revision: Some(5),
            ..msg(1, None, Some(1))
        };
        let marker = TargetChange {
            message_revision: Some(4),
            ..change(1, kind, Some(body), 7)
        };
        let mut response = ListMessageChangesResponse {
            changes: vec![marker],
            last_accept_seq: 10,
            more_available: Some(false),
        };
        assert!(validate_changes_page(0, &response).is_ok());
        response.changes[0].message_revision = Some(6);
        assert!(validate_changes_page(0, &response).is_err());
        response.changes[0].message = None;
        assert!(validate_changes_page(0, &response).is_err());
    }
    assert!(validate_changes_page(
        10,
        &ListMessageChangesResponse {
            changes: vec![],
            last_accept_seq: 12,
            more_available: Some(true)
        }
    )
    .is_ok());
    assert!(validate_changes_page(
        10,
        &ListMessageChangesResponse {
            changes: vec![],
            last_accept_seq: 10,
            more_available: Some(true)
        }
    )
    .is_err());
}

#[test]
fn method_constants_match_inventory() {
    assert_eq!(
        GET_MESSAGES_METHOD,
        "/tinkle.v1.MessagesService/GetMessages"
    );
    assert_eq!(
        LIST_MESSAGE_CHANGES_METHOD,
        "/tinkle.v1.MessagesService/ListMessageChanges"
    );
    assert_eq!(GET_HISTORY_METHOD, "/tinkle.v1.MessagesService/GetHistory");
    assert_eq!(MAX_MESSAGE_IDS_PER_REQUEST, 100);
    assert_eq!(MAX_TARGET_CHANGES_LIMIT, 500);
}

#[test]
fn updates_inventory_stays_narrow() {
    let mut updates: Vec<_> = ALL_METHODS
        .iter()
        .filter(|(m, _, _)| m.starts_with("/tinkle.v1.UpdatesService/"))
        .copied()
        .collect();
    updates.sort_unstable();
    assert_eq!(
        updates,
        [
            (
                "/tinkle.v1.UpdatesService/GetUpdateState",
                "GetUpdateStateRequest",
                "GetUpdateStateResponse"
            ),
            (
                "/tinkle.v1.UpdatesService/ListUpdates",
                "ListUpdatesRequest",
                "ListUpdatesResponse"
            ),
        ]
    );
    // No retired update-feed names survive anywhere in the inventory.
    for (method, req, resp) in ALL_METHODS {
        assert!(!method.contains("ReadUpdates"), "{method}");
        assert!(!method.contains("FollowUpdates"), "{method}");
        for name in [req, resp] {
            assert!(!name.contains("ReadUpdates"), "{name}");
            assert!(!name.contains("FollowUpdates"), "{name}");
            assert!(!name.contains("RebuildNeeded"), "{name}");
            assert!(!name.contains("PeerInput"), "{name}");
        }
    }
    // Reconciliation entries exist with exact paths and payload names.
    assert!(ALL_METHODS.contains(&(
        "/tinkle.v1.MessagesService/GetMessages",
        "GetMessagesRequest",
        "GetMessagesResponse"
    )));
    assert!(ALL_METHODS.contains(&(
        "/tinkle.v1.MessagesService/ListMessageChanges",
        "ListMessageChangesRequest",
        "ListMessageChangesResponse"
    )));
}

#[test]
fn catch_up_descriptor_has_no_connectivity_observation() {
    let set = prost_types::FileDescriptorSet::decode(tinkle_sdk_schema::proto::FILE_DESCRIPTOR_SET)
        .expect("descriptor set decodes");
    let updates = set
        .file
        .iter()
        .find(|f| f.name.as_deref() == Some("tinkle/v1/updates.proto"))
        .expect("updates.proto in descriptor");
    assert!(!set
        .file
        .iter()
        .filter(|f| f.package.as_deref() == Some("tinkle.v1"))
        .flat_map(|f| &f.message_type)
        .any(|m| m.name.as_deref() == Some("ConnectivityChanged")));
    assert_eq!(updates.service.len(), 1);
    let svc = &updates.service[0];
    assert_eq!(svc.name.as_deref(), Some("UpdatesService"));
    assert_eq!(svc.method.len(), 2);
    for method in &svc.method {
        assert!(matches!(method.name(), "GetUpdateState" | "ListUpdates"));
        assert!(!method.server_streaming() && !method.client_streaming());
    }
    // Retired RPCs are gone from every service in the package.
    for f in &set.file {
        for s in &f.service {
            for m in &s.method {
                let name = m.name.as_deref().unwrap_or("");
                assert_ne!(name, "ReadUpdates", "retired RPC survives");
                assert_ne!(name, "FollowUpdates", "retired RPC survives");
            }
        }
    }
    // Reconciliation RPCs are present on MessagesService.
    let mut found = false;
    for f in &set.file {
        for s in &f.service {
            if s.name.as_deref() == Some("MessagesService") {
                let names: Vec<&str> = s
                    .method
                    .iter()
                    .map(|m| m.name.as_deref().unwrap_or(""))
                    .collect();
                assert!(names.contains(&"GetMessages"), "{names:?}");
                assert!(names.contains(&"ListMessageChanges"), "{names:?}");
                found = true;
            }
        }
    }
    assert!(found, "MessagesService present in descriptor");
}

#[test]
fn prost_target_shape() {
    let user = Target {
        kind: Some(target::Kind::UserId(7)),
    };
    let room = Target {
        kind: Some(target::Kind::ChatId(9)),
    };
    let back = Target::decode(user.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.kind, Some(target::Kind::UserId(7)));
    let back = Target::decode(room.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.kind, Some(target::Kind::ChatId(9)));
}

#[test]
fn prost_get_messages_shape() {
    let req = GetMessagesRequest {
        target: Some(Target {
            kind: Some(target::Kind::UserId(7)),
        }),
        message_ids: vec![1, 2, 3],
    };
    let back = GetMessagesRequest::decode(req.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.message_ids, vec![1, 2, 3]);
    assert_eq!(
        back.target.and_then(|t| t.kind),
        Some(target::Kind::UserId(7))
    );

    let resp = GetMessagesResponse {
        messages: vec![msg(1, None, Some(4))],
        users: vec![],
        chats: vec![],
    };
    let back = GetMessagesResponse::decode(resp.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.messages.len(), 1);
    assert_eq!(back.messages[0].accept_seq, Some(4));
}

#[test]
fn prost_list_message_changes_shape() {
    let req = ListMessageChangesRequest {
        target: Some(Target {
            kind: Some(target::Kind::ChatId(9)),
        }),
        after_accept_seq: 10,
        limit: 100,
    };
    let back = ListMessageChangesRequest::decode(req.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.after_accept_seq, 10);
    assert_eq!(back.limit, 100);

    let resp = ListMessageChangesResponse {
        changes: vec![
            change(
                1,
                TargetChangeKind::Edited,
                Some(msg(1, Some(5), Some(3))),
                11,
            ),
            change(2, TargetChangeKind::Deleted, None, 12),
            change(3, TargetChangeKind::Revoked, None, 13),
        ],
        more_available: Some(true),
        last_accept_seq: 13,
    };
    let back =
        ListMessageChangesResponse::decode(resp.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(back.changes.len(), 3);
    assert_eq!(back.more_available, Some(true));
    assert_eq!(back.last_accept_seq, 13);
    // All four kind values exist with stable discriminants.
    assert_eq!(TargetChangeKind::Unspecified as i32, 0);
    assert_eq!(TargetChangeKind::Edited as i32, 1);
    assert_eq!(TargetChangeKind::Deleted as i32, 2);
    assert_eq!(TargetChangeKind::Revoked as i32, 3);
    assert!(back.changes[0].message.is_some());
    assert!(back.changes[1].message.is_none());
}

#[test]
fn prost_message_accept_seq_and_history_more() {
    let dated = msg(1, Some(5), Some(11));
    assert_eq!(dated.accept_seq, Some(11));
    let legacy = msg(2, None, None);
    assert_eq!(legacy.accept_seq, None);

    for more in [Some(true), Some(false), None] {
        let resp = GetHistoryResponse {
            more_available: more,
            ..Default::default()
        };
        let back = GetHistoryResponse::decode(resp.encode_to_vec().as_slice()).expect("decodes");
        assert_eq!(back.more_available, more);
    }
}

fn edited(id: i64, at: i64) -> TargetChange {
    change(
        id,
        TargetChangeKind::Edited,
        Some(msg(id, None, Some(at))),
        at,
    )
}

#[test]
fn changes_page_accepts_ordered_pages() {
    // Caught-up empty page echoes the cursor.
    for more in [Some(false), None] {
        let resp = ListMessageChangesResponse {
            changes: vec![],
            more_available: more,
            last_accept_seq: 10,
        };
        let page = validate_changes_page(10, &resp).expect("empty page validates");
        assert!(page.changes.is_empty());
        assert_eq!(page.last_accept_seq, 10);
        assert_eq!(
            page.more,
            if more == Some(false) {
                PageMore::No
            } else {
                PageMore::Unknown
            }
        );
    }
    // Non-empty page: strictly ascending, cursor at the last change.
    let resp = ListMessageChangesResponse {
        changes: vec![
            edited(1, 11),
            change(2, TargetChangeKind::Deleted, None, 12),
            change(3, TargetChangeKind::Revoked, None, 15),
        ],
        more_available: Some(true),
        last_accept_seq: 15,
    };
    let page = validate_changes_page(10, &resp).expect("ordered page validates");
    assert_eq!(page.changes.len(), 3);
    assert_eq!(page.last_accept_seq, 15);
    assert_eq!(page.more, PageMore::Yes);

    let tail = ListMessageChangesResponse {
        changes: vec![edited(4, 16)],
        more_available: Some(false),
        last_accept_seq: 16,
    };
    let page = validate_changes_page(15, &tail).expect("tail page validates");
    assert_eq!(page.more, PageMore::No);
}

#[test]
fn changes_page_rejects_violations() {
    let good = || ListMessageChangesResponse {
        changes: vec![
            edited(1, 11),
            change(2, TargetChangeKind::Deleted, None, 12),
        ],
        more_available: Some(false),
        last_accept_seq: 12,
    };
    // Non-ascending accept_seq.
    let mut bad = good();
    bad.changes[1].accept_seq = 11;
    assert!(validate_changes_page(10, &bad).is_err());
    // Duplicate accept_seq.
    let mut bad = good();
    bad.changes[1].accept_seq = 11;
    bad.last_accept_seq = 11;
    assert!(validate_changes_page(10, &bad).is_err());
    // Change at or below the requesting cursor.
    let mut bad = good();
    bad.changes[0].accept_seq = 10;
    bad.last_accept_seq = 12;
    assert!(validate_changes_page(10, &bad).is_err());
    // A processed horizon may cover filtered positions after the final marker.
    let mut bad = good();
    bad.last_accept_seq = 13;
    assert!(validate_changes_page(10, &bad).is_ok());
    let mut bad = good();
    bad.last_accept_seq = 11;
    assert!(validate_changes_page(10, &bad).is_err());
    // Cursor must never move backward.
    let bad = good();
    assert!(validate_changes_page(13, &bad).is_err());
    // A filtered empty page can still advance the stable processed horizon.
    let bad = ListMessageChangesResponse {
        changes: vec![],
        more_available: Some(false),
        last_accept_seq: 11,
    };
    assert!(validate_changes_page(10, &bad).is_ok());
    // Empty page claiming more is a protocol violation.
    let bad = ListMessageChangesResponse {
        changes: vec![],
        more_available: Some(true),
        last_accept_seq: 10,
    };
    assert!(validate_changes_page(10, &bad).is_err());
    // Edited changes must carry the body.
    let bad = ListMessageChangesResponse {
        changes: vec![change(1, TargetChangeKind::Edited, None, 11)],
        more_available: None,
        last_accept_seq: 11,
    };
    assert!(validate_changes_page(10, &bad).is_err());
    // Edited bodies must match the change's message id.
    let bad = ListMessageChangesResponse {
        changes: vec![change(
            1,
            TargetChangeKind::Edited,
            Some(msg(2, None, Some(11))),
            11,
        )],
        more_available: None,
        last_accept_seq: 11,
    };
    assert!(validate_changes_page(10, &bad).is_err());
    // Deleted/revoked changes must not carry a body.
    for kind in [TargetChangeKind::Deleted, TargetChangeKind::Revoked] {
        let bad = ListMessageChangesResponse {
            changes: vec![change(1, kind, Some(msg(1, None, None)), 11)],
            more_available: None,
            last_accept_seq: 11,
        };
        assert!(validate_changes_page(10, &bad).is_err());
    }
    // Unspecified and unknown kinds are rejected.
    let bad = ListMessageChangesResponse {
        changes: vec![change(1, TargetChangeKind::Unspecified, None, 11)],
        more_available: None,
        last_accept_seq: 11,
    };
    assert!(validate_changes_page(10, &bad).is_err());
    let mut bad = good();
    bad.changes[0].kind = 99;
    assert!(validate_changes_page(10, &bad).is_err());
}

#[test]
fn accept_seq_decisions() {
    use AcceptSeqDecision::*;
    assert_eq!(accept_seq_decision(Some(5), Some(7)), Newer);
    // Equal tokens are normal for edits (stable across mutations): fall
    // back to edit_date instead of voting stale.
    assert_eq!(accept_seq_decision(Some(5), Some(5)), UnknownOrder);
    assert_eq!(accept_seq_decision(Some(5), Some(3)), DuplicateOrStale);
    assert_eq!(accept_seq_decision(Some(5), None), UnknownOrder);
    assert_eq!(accept_seq_decision(None, Some(3)), UnknownOrder);
    assert_eq!(accept_seq_decision(None, None), UnknownOrder);
}

#[test]
fn chunk_message_ids_batches() {
    assert!(chunk_message_ids(&[]).is_empty());
    let one: Vec<i64> = (1..=100).collect();
    assert_eq!(chunk_message_ids(&one), vec![one.clone()]);
    let over: Vec<i64> = (1..=101).collect();
    let chunks = chunk_message_ids(&over);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].len(), 100);
    assert_eq!(chunks[1], vec![101]);
    let many: Vec<i64> = (1..=250).collect();
    let chunks = chunk_message_ids(&many);
    assert_eq!(chunks.len(), 3);
    assert_eq!(
        [chunks[0].len(), chunks[1].len(), chunks[2].len()],
        [100, 100, 50]
    );
    // Order preserved across chunk boundaries.
    let flat: Vec<i64> = chunks.into_iter().flatten().collect();
    assert_eq!(flat, many);
}

#[test]
fn fresher_body_prefers_later_edit_date() {
    let undated = msg(1, None, Some(3));
    let old = msg(1, Some(10), Some(3));
    let new = msg(1, Some(20), Some(3));
    assert!(!fresher_body(&undated, &undated));
    assert!(!fresher_body(&old, &undated), "absent never beats dated");
    assert!(fresher_body(&undated, &old), "dated beats absent");
    assert!(fresher_body(&old, &new));
    assert!(!fresher_body(&new, &old));
    assert!(
        !fresher_body(&old, &msg(1, Some(10), Some(3))),
        "equal is not fresher"
    );
}

#[test]
fn target_keys_and_parts() {
    assert_eq!(target_key_for(&target::Kind::UserId(7)), "target:user:7");
    assert_eq!(target_key_for(&target::Kind::ChatId(9)), "target:room:9");

    let user = target_from_parts("user", 7).expect("user target");
    assert_eq!(user.kind, Some(target::Kind::UserId(7)));
    for roomy in ["room", "chat"] {
        let room = target_from_parts(roomy, 9).expect("room target");
        assert_eq!(room.kind, Some(target::Kind::ChatId(9)));
    }
    assert!(target_from_parts("user", 0).is_err());
    assert!(target_from_parts("room", -3).is_err());
    assert!(target_from_parts("dm", 7).is_err());
    assert!(target_from_parts("", 7).is_err());
    assert!(target_from_parts("User", 7).is_err());
}

#[test]
/// Type URLs, not compatible protobuf field numbers, select notification behavior.
fn notification_dispatch_never_guesses_session_or_connectivity_payloads() {
    use tinkle_sdk_schema::{
        proto::SessionChanged,
        sync::{notification, Notification},
    };
    let session = SessionChanged {
        session_id: "78e5c289-656b-4428-a091-2dddf6828465".into(),
    };
    let any = |url: &str, value: Vec<u8>| {
        prost_types::Any {
            type_url: url.into(),
            value,
        }
        .encode_to_vec()
    };
    let url = "type.googleapis.com/tinkle.v1.SessionChanged";
    assert!(matches!(
        notification(&any(url, session.encode_to_vec())).unwrap(),
        Notification::SessionChanged(_)
    ));
    for value in [
        vec![],
        vec![255],
        SessionChanged {
            session_id: "not-a-session".into(),
        }
        .encode_to_vec(),
    ] {
        assert!(notification(&any(url, value)).is_err());
    }
    assert!(matches!(
        notification(&any(
            "other/tinkle.v1.SessionChanged",
            session.encode_to_vec()
        ))
        .unwrap(),
        Notification::Hint
    ));
    assert!(matches!(
        notification(&session.encode_to_vec()).unwrap(),
        Notification::Hint
    ));
    assert!(matches!(
        notification(&any(
            "type.googleapis.com/tinkle.v1.ConnectivityChanged",
            vec![0xff]
        ))
        .unwrap(),
        Notification::UnselectedUpdate
    ));
}

#[test]
fn reconciliation_required_checks_the_inner_payload() {
    use tinkle_sdk_schema::{
        proto::ReconciliationRequired,
        sync::{notification, Notification, SyncError},
    };

    let any = |value| {
        prost_types::Any {
            type_url: "type.googleapis.com/tinkle.v1.ReconciliationRequired".into(),
            value,
        }
        .encode_to_vec()
    };
    assert!(matches!(
        notification(&any(ReconciliationRequired {}.encode_to_vec())),
        Ok(Notification::ReconciliationRequired)
    ));
    assert!(matches!(
        notification(&any(vec![0xff])),
        Err(SyncError::Malformed(_))
    ));
}

#[test]
fn published_update_tags_and_presence_fields_match_the_new_epoch() {
    let set = prost_types::FileDescriptorSet::decode(tinkle_sdk_schema::proto::FILE_DESCRIPTOR_SET)
        .expect("descriptor set decodes");
    let message = |name| {
        set.file
            .iter()
            .filter(|f| f.package() == "tinkle.v1")
            .flat_map(|f| &f.message_type)
            .find(|m| m.name() == name)
            .unwrap()
    };
    let update = message("Update");
    let tag = |name| {
        update
            .field
            .iter()
            .find(|f| f.name() == name)
            .unwrap()
            .number()
    };
    assert_eq!(update.field.len(), 78);
    assert_eq!(tag("bot_launch_target_changed"), 49);
    assert_eq!(tag("room_online_count_changed"), 53);
    assert_eq!(tag("call_changed"), 57);
    assert_eq!(tag("call_signals_available"), 58);
    assert_eq!(tag("group_call_access_changed"), 66);
    let user_data = message("User")
        .nested_type
        .iter()
        .find(|m| m.name() == "UserData")
        .unwrap();
    for projection in [user_data, message("GetUserCompleteResponse")] {
        let field = projection
            .field
            .iter()
            .find(|f| f.name() == "presence")
            .unwrap();
        assert_eq!(field.number(), 13);
        assert_eq!(field.type_name(), ".tinkle.v1.UserPresence");
    }
}

#[test]
fn update_binding_checks_version_before_decoding() {
    use tinkle_sdk_schema::sync::{notification, Notification, CALL_UPDATE_URL, DIALOG_UPDATE_URL};
    let any = |url: &str, value: &[u8]| {
        prost_types::Any {
            type_url: url.into(),
            value: value.to_vec(),
        }
        .encode_to_vec()
    };
    for (old, current) in [
        (
            "type.tinkle.org/syntra/call-updates/v1/tinkle.v1.Update",
            CALL_UPDATE_URL,
        ),
        (
            "type.tinkle.org/syntra/dialog-updates/v1/tinkle.v1.Update",
            DIALOG_UPDATE_URL,
        ),
    ] {
        // Old call_changed tag 58 is a syntactically valid call_signals_available on #69.
        let shifted = [0xd2, 0x03, 0x00];
        for value in [&shifted[..], &[0xff][..]] {
            assert!(matches!(
                notification(&any(old, value)).unwrap(),
                Notification::UnselectedUpdate
            ));
        }
        assert!(notification(&any(current, &[0xff])).is_err());
        let decoded = match notification(&any(current, &shifted)).unwrap() {
            Notification::CallUpdate(update) if current == CALL_UPDATE_URL => update,
            Notification::DialogUpdate(update) if current == DIALOG_UPDATE_URL => update,
            _ => panic!("wrong application binding for {current}"),
        };
        assert!(matches!(
            decoded.change,
            Some(tinkle_sdk_schema::proto::update::Change::CallSignalsAvailable(_))
        ));
    }
}
