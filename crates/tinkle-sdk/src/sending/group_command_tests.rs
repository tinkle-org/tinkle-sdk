//! Unary group controls, presentation admissions and owner history on a Returning peer.
use super::*;
use crate::direct_calls::millis;
use p::call_presentation_endpoint::Endpoint;
use p::call_reference::Kind::{self, CallId, GroupCallId};
use prost_types::Timestamp;
use tinkle_sdk_schema::methods::callsservice as c;
use wire::{joined, message, scalar};

macro_rules! routes {
    ($($method:ident => $name:ident),+ $(,)?) => {
        const METHODS: [&str; 19] = [$(c::$method),+];

        async fn typed(client: &Client, method: &str, bytes: &[u8]) -> Result<Vec<u8>, TinkleError> {
            let api = client.calls();
            Ok(match method {
                $(c::$method => api.$name(prost::Message::decode(bytes).unwrap()).await?.encode_to_vec(),)+
                _ => unreachable!(),
            })
        }
    };
}

routes! {
    CREATE_GROUP_CALL => create_group_call,
    START_SCHEDULED_GROUP_CALL => start_scheduled_group_call,
    CANCEL_SCHEDULED_GROUP_CALL => cancel_scheduled_group_call,
    SET_GROUP_CALL_START_REMINDER => set_group_call_start_reminder,
    SET_GROUP_CALL_TITLE => set_group_call_title,
    UPDATE_GROUP_CALL_SETTINGS => update_group_call_settings,
    INVITE_GROUP_CALL_PARTICIPANTS => invite_group_call_participants,
    DECLINE_GROUP_CALL_INVITATION => decline_group_call_invitation,
    JOIN_GROUP_CALL => join_group_call,
    LEAVE_GROUP_CALL => leave_group_call,
    RESTART_GROUP_CALL_CONNECTION => restart_group_call_connection,
    SET_GROUP_CALL_MEDIA_STATE => set_group_call_media_state,
    SET_GROUP_CALL_HAND_RAISED => set_group_call_hand_raised,
    REMOVE_GROUP_CALL_PARTICIPANT => remove_group_call_participant,
    SET_GROUP_CALL_PARTICIPANT_ROLE => set_group_call_participant_role,
    SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS => set_group_call_participant_restrictions,
    START_CALL_PRESENTATION => start_call_presentation,
    STOP_CALL_PRESENTATION => stop_call_presentation,
    DELETE_CALL_HISTORY => delete_call_history,
}

fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

fn key(ms: u64) -> String {
    format!("{:08x}-{:04x}-7abc-8abc-abcdef123456", ms >> 16, ms & 65535)
}

fn fresh() -> String {
    crate::direct_calls::new_key(millis().unwrap() - 1000)
}

fn noncanonical_keys() -> [String; 4] {
    // Fixed hex letters make the case, version and variant mutations deterministic.
    let valid = key(millis().unwrap() - 1000);
    [
        String::new(),
        valid.to_uppercase(),
        valid.replace("-7abc-", "-4abc-"),
        valid.replace("-8abc-", "-cabc-"),
    ]
}

const ROOM_TARGET: p::RoomQueryTarget = p::RoomQueryTarget {
    room: Some(p::room_query_target::Room::ChatId(7)),
};

fn create() -> p::CreateGroupCallRequest {
    p::CreateGroupCallRequest {
        target: Some(ROOM_TARGET),
        title: "é".repeat(64),
        settings: Some(Default::default()),
        scheduled_for: Some(at((millis().unwrap() / 1000) as i64 + 3600)),
        idempotency_key: fresh(),
    }
}

fn join() -> p::JoinGroupCallRequest {
    p::JoinGroupCallRequest {
        group_call_id: 17,
        previous_participant_id: 51,
        idempotency_key: fresh(),
    }
}

fn invite(user_ids: Vec<i64>) -> p::InviteGroupCallParticipantsRequest {
    p::InviteGroupCallParticipantsRequest {
        group_call_id: 17,
        user_ids,
        idempotency_key: fresh(),
    }
}

fn invited(ids: Vec<i64>) -> Vec<u8> {
    p::InviteGroupCallParticipantsResponse {
        invitation_ids: ids,
        updates: vec![],
    }
    .encode_to_vec()
}

fn session(generation: u64) -> p::GroupCallSession {
    p::GroupCallSession {
        group_call_id: 17,
        participant_id: 52,
        session_id: "private binding".into(),
        generation,
    }
}

fn invalid_sessions() -> [p::GroupCallSession; 5] {
    let mut bad = std::array::from_fn(|_| session(3));
    bad[0].group_call_id = -1;
    bad[1].participant_id = 0;
    bad[2].session_id.clear();
    bad[3].session_id = "é".repeat(65);
    bad[4].generation = 0;
    bad
}

fn connection() -> p::GroupCallConnection {
    p::GroupCallConnection {
        session: Some(session(9)),
        relay_only: true,
        ice_servers: vec![p::call_connection::IceServer {
            urls: vec!["turns:fixture.invalid".into()],
            username: "fixture".into(),
            credential: "private fixture".into(),
            expires_at: Some(at(4_102_444_800)),
        }],
    }
}

fn report(sequence: u64, mids: &[&str]) -> Vec<u8> {
    p::SetGroupCallMediaStateRequest {
        session: Some(session(3)),
        sequence,
        published_mids: mids.iter().map(|&s| s.into()).collect(),
    }
    .encode_to_vec()
}

fn presentation(group: bool) -> (p::StartCallPresentationRequest, p::CallPresentation) {
    let (endpoint, kind) = if group {
        (Endpoint::Group(session(3)), GroupCallId(17))
    } else {
        (
            Endpoint::Direct(p::CallSession {
                call_id: 17,
                session_id: "private direct".into(),
                generation: 3,
            }),
            CallId(17),
        )
    };
    let presentation_id = fresh();
    (
        p::StartCallPresentationRequest {
            endpoint: Some(p::CallPresentationEndpoint {
                endpoint: Some(endpoint),
            }),
            presentation_id: presentation_id.clone(),
        },
        p::CallPresentation {
            call: Some(p::CallReference { kind: Some(kind) }),
            presentation_id,
            presenter_user_id: 42,
            participant_id: group.then_some(52),
            started_at: Some(at((millis().unwrap() / 1000) as i64)),
        },
    )
}

fn nested(value: impl prost::Message) -> Vec<u8> {
    message(1, value.encode_to_vec())
}

fn refs(tag: u32, kinds: &[Kind]) -> Vec<u8> {
    joined(
        kinds
            .iter()
            .map(|&kind| message(tag, p::CallReference { kind: Some(kind) }.encode_to_vec())),
    )
}

const HISTORY: [Kind; 4] = [CallId(17), GroupCallId(17), GroupCallId(8), CallId(6)];

fn partition(deleted: &[Kind], unavailable: &[Kind]) -> Vec<u8> {
    joined([refs(1, deleted), refs(2, unavailable)])
}

// Request, result without updates, and the response's repeated Update field.
fn command(method: &str) -> (Vec<u8>, Vec<u8>, u32) {
    let id = scalar(1, 17);
    let actor = nested(session(3));
    let ack = |request| (request, vec![], 1);
    match method {
        c::CREATE_GROUP_CALL => (create().encode_to_vec(), id, 2),
        c::START_SCHEDULED_GROUP_CALL | c::CANCEL_SCHEDULED_GROUP_CALL => ack(id),
        c::SET_GROUP_CALL_START_REMINDER => ack(joined([id, scalar(2, 1)])),
        c::SET_GROUP_CALL_TITLE => ack(joined([id, message(2, b"Title")])),
        c::UPDATE_GROUP_CALL_SETTINGS => ack(joined([id, message(2, []), scalar(3, u64::MAX)])),
        c::INVITE_GROUP_CALL_PARTICIPANTS => (
            invite(vec![73, 61]).encode_to_vec(),
            invited(vec![91, 80]),
            2,
        ),
        c::DECLINE_GROUP_CALL_INVITATION => ack(joined([id, scalar(2, 91)])),
        c::JOIN_GROUP_CALL => (join().encode_to_vec(), actor, 2),
        c::LEAVE_GROUP_CALL => ack(actor),
        c::RESTART_GROUP_CALL_CONNECTION => (actor, nested(connection()), 2),
        c::SET_GROUP_CALL_MEDIA_STATE => {
            ack(report(u64::MAX, &["a", "A", "abc-_", "1234567890123456"]))
        }
        c::SET_GROUP_CALL_HAND_RAISED => ack(joined([actor, scalar(2, 1)])),
        c::REMOVE_GROUP_CALL_PARTICIPANT => ack(joined([actor, scalar(2, 61)])),
        c::SET_GROUP_CALL_PARTICIPANT_ROLE => ack(joined([actor, scalar(2, 61), scalar(3, 3)])),
        c::SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS => {
            ack(joined([actor, scalar(2, 61), message(3, [])]))
        }
        c::START_CALL_PRESENTATION => {
            let (request, grant) = presentation(true);
            (request.encode_to_vec(), nested(grant), 2)
        }
        c::STOP_CALL_PRESENTATION => ack(presentation(false).0.encode_to_vec()),
        c::DELETE_CALL_HISTORY => {
            let [a, b, c, d] = HISTORY;
            (refs(1, &HISTORY), partition(&[a, c], &[b, d]), 3)
        }
        _ => unreachable!(),
    }
}

async fn raw(
    client: &Client,
    calls: &mut Calls,
    method: &str,
    request: &[u8],
    reply: Vec<u8>,
) -> Result<Vec<u8>, TinkleError> {
    exchange(
        calls,
        method,
        request,
        reply,
        client.call_raw(method, request.to_vec(), 3000),
    )
    .await
}

async fn bad_reply(
    client: &Client,
    calls: &mut Calls,
    method: &str,
    request: &[u8],
    reply: Vec<u8>,
) {
    let result = exchange(
        calls,
        method,
        request,
        reply,
        typed(client, method, request),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Codec(_))), "{method}");
    assert!(!result.unwrap_err().to_string().contains("private"));
}

async fn reject(client: &Client, method: &str, bytes: Vec<u8>) {
    assert!(
        matches!(
            client.call_raw(method, bytes, 300).await,
            Err(TinkleError::Codec(_))
        ),
        "{method}"
    );
}

#[tokio::test]
async fn typed_and_raw_preserve_original_requests_and_extract_only_the_result() {
    let (client, host, mut calls) = connected(None).await;
    for method in METHODS {
        let (request, receipt, tag) = command(method);
        let hint = sibling(
            tag,
            Change::GroupCallParticipantsChanged(p::GroupCallParticipantsChanged {
                group_call_id: 23,
                participants_revision: 9,
            }),
        );
        let mixed = joined([
            hint.clone(),
            message(tag, [255]),
            receipt.clone(),
            message(tag, message(999, [])),
            hint,
        ]);
        let actual = exchange(
            &mut calls,
            method,
            &request,
            mixed.clone(),
            typed(&client, method, &request),
        )
        .await
        .unwrap();
        assert_eq!(actual, receipt, "{method}");
        // Explicit defaults, unpacked repeated IDs and field order must survive the raw route.
        let original = match method {
            c::SET_GROUP_CALL_START_REMINDER => joined([scalar(2, 0), scalar(1, 17)]),
            c::INVITE_GROUP_CALL_PARTICIPANTS => joined([
                message(3, fresh()),
                scalar(2, 73),
                scalar(1, 17),
                scalar(2, 61),
            ]),
            c::SET_GROUP_CALL_HAND_RAISED => joined([scalar(2, 0), nested(session(3))]),
            _ => request.clone(),
        };
        assert_eq!(
            raw(&client, &mut calls, method, &original, mixed)
                .await
                .unwrap(),
            receipt,
            "{method}"
        );
        assert_eq!(
            raw(&client, &mut calls, method, &request, receipt.clone())
                .await
                .unwrap(),
            receipt,
            "{method}"
        );
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn malformed_originals_never_dispatch_and_bad_results_never_become_empty_success() {
    let (client, host, mut calls) = connected(None).await;
    for method in METHODS {
        let (request, receipt, tag) = command(method);
        for bad in [
            vec![],
            request.repeat(2),
            joined([request.clone(), scalar(99, 1)]),
        ] {
            reject(&client, method, bad).await;
        }
        assert!(calls.is_empty());
        for bad in [
            joined([receipt.clone(), scalar(tag, 1)]),
            joined([receipt.clone(), scalar(99, 1)]),
            joined([receipt.clone(), vec![255]]),
        ] {
            assert!(
                matches!(
                    raw(&client, &mut calls, method, &request, bad).await,
                    Err(TinkleError::Codec(_))
                ),
                "{method}"
            );
        }
        if !receipt.is_empty() {
            for bad in [
                vec![],
                receipt.repeat(2),
                sibling(tag, Change::CallHistoryChanged(Default::default())),
            ] {
                bad_reply(&client, &mut calls, method, &request, bad).await;
            }
        }
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn keyed_commands_reject_stale_noncanonical_or_invalid_arguments_locally() {
    let (client, host, mut calls) = connected(None).await;
    let now = millis().unwrap();
    for invalid in noncanonical_keys()
        .into_iter()
        .chain([key(now - 90_000_000), key(now + 86_400_000)])
    {
        let (mut create, mut join, mut invite) = (create(), join(), invite(vec![73]));
        create.idempotency_key = invalid.clone();
        join.idempotency_key = invalid.clone();
        invite.idempotency_key = invalid;
        for (method, bytes) in [
            (c::CREATE_GROUP_CALL, create.encode_to_vec()),
            (c::JOIN_GROUP_CALL, join.encode_to_vec()),
            (c::INVITE_GROUP_CALL_PARTICIPANTS, invite.encode_to_vec()),
        ] {
            tokio::select! {
                _ = calls.recv() => panic!("invalid key dispatched by {method}"),
                result = tokio::time::timeout(WAIT, typed(&client, method, &bytes)) =>
                    assert!(matches!(result.unwrap(), Err(TinkleError::Codec(_))), "{method}"),
            }
            reject(&client, method, bytes).await;
        }
    }
    for invalid in [
        p::CreateGroupCallRequest {
            target: None,
            ..create()
        },
        p::CreateGroupCallRequest {
            target: Some(Default::default()),
            ..create()
        },
        p::CreateGroupCallRequest {
            title: "é".repeat(65),
            ..create()
        },
        p::CreateGroupCallRequest {
            scheduled_for: Some(at(1)),
            ..create()
        },
        p::CreateGroupCallRequest {
            scheduled_for: Some(at(4_102_444_800)),
            ..create()
        },
    ] {
        reject(&client, c::CREATE_GROUP_CALL, invalid.encode_to_vec()).await;
    }
    reject(
        &client,
        c::JOIN_GROUP_CALL,
        p::JoinGroupCallRequest {
            previous_participant_id: -1,
            ..join()
        }
        .encode_to_vec(),
    )
    .await;
    for users in [
        vec![],
        vec![73, 73],
        vec![73, 0],
        vec![-1],
        vec![73, 42],
        (100..151).collect(),
    ] {
        reject(
            &client,
            c::INVITE_GROUP_CALL_PARTICIPANTS,
            invite(users).encode_to_vec(),
        )
        .await;
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn invitations_preserve_order_and_require_one_distinct_positive_id_per_target() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::INVITE_GROUP_CALL_PARTICIPANTS;
    let request = invite(vec![73, 61]).encode_to_vec();
    for ids in [
        vec![91],
        vec![91, 80, 79],
        vec![91, 91],
        vec![91, 0],
        vec![-1, 80],
    ] {
        bad_reply(&client, &mut calls, method, &request, invited(ids)).await;
    }
    let batch = invite((100..150).rev().collect()).encode_to_vec();
    let receipt = invited((200..250).rev().collect());
    assert_eq!(
        raw(&client, &mut calls, method, &batch, receipt.clone())
            .await
            .unwrap(),
        receipt
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn controls_require_valid_selectors_complete_replacements_and_non_self_moderation() {
    let (client, host, mut calls) = connected(None).await;
    let id = scalar(1, 17);
    let actor = nested(session(3));
    for (method, request) in [
        (c::START_SCHEDULED_GROUP_CALL, scalar(1, 0)),
        (c::CANCEL_SCHEDULED_GROUP_CALL, scalar(1, u64::MAX)),
        (c::SET_GROUP_CALL_START_REMINDER, scalar(2, 1)),
        (
            c::SET_GROUP_CALL_START_REMINDER,
            joined([id.clone(), scalar(2, 2)]),
        ),
        (
            c::SET_GROUP_CALL_TITLE,
            joined([id.clone(), message(2, "é".repeat(65))]),
        ),
        (
            c::UPDATE_GROUP_CALL_SETTINGS,
            joined([id.clone(), scalar(3, 1)]),
        ),
        (
            c::UPDATE_GROUP_CALL_SETTINGS,
            joined([id.clone(), message(2, [])]),
        ),
        (c::DECLINE_GROUP_CALL_INVITATION, id.clone()),
        (c::DECLINE_GROUP_CALL_INVITATION, scalar(2, 91)),
        (
            c::SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS,
            joined([actor.clone(), scalar(2, 61)]),
        ),
        (
            c::SET_GROUP_CALL_HAND_RAISED,
            joined([actor.clone(), scalar(2, 2)]),
        ),
    ] {
        reject(&client, method, request).await;
    }
    for target in [0, 52, u64::MAX] {
        let base = joined([actor.clone(), scalar(2, target)]);
        reject(&client, c::REMOVE_GROUP_CALL_PARTICIPANT, base.clone()).await;
        reject(
            &client,
            c::SET_GROUP_CALL_PARTICIPANT_ROLE,
            joined([base.clone(), scalar(3, 2)]),
        )
        .await;
        reject(
            &client,
            c::SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS,
            joined([base, message(3, [])]),
        )
        .await;
    }
    let method = c::SET_GROUP_CALL_PARTICIPANT_ROLE;
    for role in [0, 4, 5] {
        reject(
            &client,
            method,
            joined([actor.clone(), scalar(2, 61), scalar(3, role)]),
        )
        .await;
    }
    assert!(calls.is_empty());
    for role in 1..=3 {
        let request = joined([actor.clone(), scalar(2, 61), scalar(3, role)]);
        raw(&client, &mut calls, method, &request, vec![])
            .await
            .unwrap();
    }
    raw(&client, &mut calls, c::SET_GROUP_CALL_TITLE, &id, vec![])
        .await
        .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn reports_are_generation_scoped_and_only_accept_distinct_sdp_mid_tokens() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::SET_GROUP_CALL_MEDIA_STATE;
    reject(&client, method, report(0, &[])).await;
    for mids in [
        &[""][..],
        &["a", "a"],
        &["1", "2", "3", "4", "5"],
        &["12345678901234567"],
        &["é"],
        &["a b"],
        &["a/b"],
        &["a:b"],
        &["a\n"],
    ] {
        reject(&client, method, report(1, mids)).await;
    }
    assert!(calls.is_empty());
    raw(&client, &mut calls, method, &report(1, &[]), vec![])
        .await
        .unwrap();
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn session_commands_require_all_four_fields_without_merged_bindings() {
    let (client, host, calls) = connected(None).await;
    for bad in invalid_sessions() {
        let actor = nested(bad);
        for (method, tail) in [
            (c::LEAVE_GROUP_CALL, vec![]),
            (c::RESTART_GROUP_CALL_CONNECTION, vec![]),
            (c::SET_GROUP_CALL_MEDIA_STATE, scalar(2, 1)),
            (c::SET_GROUP_CALL_HAND_RAISED, scalar(2, 1)),
            (c::REMOVE_GROUP_CALL_PARTICIPANT, scalar(2, 61)),
            (
                c::SET_GROUP_CALL_PARTICIPANT_ROLE,
                joined([scalar(2, 61), scalar(3, 2)]),
            ),
            (
                c::SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS,
                joined([scalar(2, 61), message(3, [])]),
            ),
        ] {
            reject(&client, method, joined([actor.clone(), tail])).await;
        }
    }
    let merged = message(1, joined([scalar(2, 53), session(3).encode_to_vec()]));
    reject(&client, c::LEAVE_GROUP_CALL, merged).await;
    reject(
        &client,
        c::RESTART_GROUP_CALL_CONNECTION,
        nested(session(u64::MAX)),
    )
    .await;
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn create_and_join_require_positive_new_identities_and_an_exact_private_session() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::CREATE_GROUP_CALL;
    let request = create().encode_to_vec();
    for id in [0, u64::MAX] {
        bad_reply(&client, &mut calls, method, &request, scalar(1, id)).await;
    }
    let method = c::JOIN_GROUP_CALL;
    let request = join().encode_to_vec();
    let mut foreign = session(3);
    foreign.group_call_id = 18;
    let mut predecessor = session(3);
    predecessor.participant_id = 51;
    for bad in invalid_sessions().into_iter().chain([foreign, predecessor]) {
        bad_reply(&client, &mut calls, method, &request, nested(bad)).await;
    }
    let merged = message(1, joined([scalar(1, 18), session(3).encode_to_vec()]));
    bad_reply(&client, &mut calls, method, &request, merged).await;
    let first = p::JoinGroupCallRequest {
        previous_participant_id: 0,
        ..join()
    }
    .encode_to_vec();
    let receipt = nested(p::GroupCallSession {
        session_id: "é".repeat(64),
        ..session(1)
    });
    assert_eq!(
        raw(&client, &mut calls, method, &first, receipt.clone())
            .await
            .unwrap(),
        receipt
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn restart_advances_generation_without_changing_binding_and_requires_usable_relays() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::RESTART_GROUP_CALL_CONNECTION;
    let request = nested(session(3));
    for endpoint in [
        None,
        Some(session(2)),
        Some(session(3)),
        Some(p::GroupCallSession {
            group_call_id: 18,
            ..session(9)
        }),
        Some(p::GroupCallSession {
            participant_id: 53,
            ..session(9)
        }),
        Some(p::GroupCallSession {
            session_id: "private replacement".into(),
            ..session(9)
        }),
    ] {
        let bad = p::GroupCallConnection {
            session: endpoint,
            ..connection()
        };
        bad_reply(&client, &mut calls, method, &request, nested(bad)).await;
    }
    let server = connection().ice_servers.remove(0);
    let mut bad = connection();
    bad.relay_only = false;
    bad_reply(&client, &mut calls, method, &request, nested(bad)).await;
    for ice_servers in [
        vec![],
        vec![server.clone(); 9],
        vec![
            server.clone(),
            p::call_connection::IceServer {
                expires_at: Some(at(1)),
                ..server.clone()
            },
        ],
        vec![p::call_connection::IceServer {
            urls: vec!["stun:fixture.invalid".into()],
            ..server.clone()
        }],
        vec![p::call_connection::IceServer {
            credential: String::new(),
            ..server
        }],
    ] {
        let bad = p::GroupCallConnection {
            ice_servers,
            ..connection()
        };
        bad_reply(&client, &mut calls, method, &request, nested(bad)).await;
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn presentations_bind_one_endpoint_owner_share_and_admission_time() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::START_CALL_PRESENTATION;
    for group in [false, true] {
        let (start, grant) = presentation(group);
        let request = start.encode_to_vec();
        let receipt = nested(grant.clone());
        assert_eq!(
            raw(&client, &mut calls, method, &request, receipt.clone())
                .await
                .unwrap(),
            receipt
        );
        raw(
            &client,
            &mut calls,
            c::STOP_CALL_PRESENTATION,
            &request,
            vec![],
        )
        .await
        .unwrap();
        let mut invalid = vec![grant; 9];
        invalid[0].presenter_user_id = 43;
        invalid[1].participant_id = (!group).then_some(52);
        invalid[2].participant_id = Some(53);
        invalid[3].presentation_id = key(millis().unwrap() - 10_000);
        invalid[4].call = presentation(!group).1.call;
        invalid[5].call.as_mut().unwrap().kind =
            Some(if group { GroupCallId(18) } else { CallId(18) });
        invalid[6].started_at = None;
        invalid[7].started_at = Some(at(0));
        invalid[8].started_at.as_mut().unwrap().nanos = 1_000_000_000;
        for bad in invalid {
            bad_reply(&client, &mut calls, method, &request, nested(bad)).await;
        }
    }
    let direct = nested(p::CallSession {
        call_id: 17,
        session_id: "private".into(),
        generation: 3,
    });
    let group = message(2, session(3).encode_to_vec());
    for method in [method, c::STOP_CALL_PRESENTATION] {
        for endpoint in [
            vec![],
            message(2, session(0).encode_to_vec()),
            nested(p::CallSession {
                call_id: 17,
                generation: 3,
                ..Default::default()
            }),
            joined([direct.clone(), group.clone()]),
        ] {
            reject(
                &client,
                method,
                joined([message(1, endpoint), message(2, fresh())]),
            )
            .await;
        }
        for id in noncanonical_keys() {
            reject(
                &client,
                method,
                joined([message(1, &group), message(2, id)]),
            )
            .await;
        }
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

fn withdrawn(group_call_id: i64) -> Vec<u8> {
    sibling(
        2,
        Change::GroupCallAccessChanged(p::GroupCallAccessChanged { group_call_id }),
    )
}

fn terminal(group_call_id: i64) -> Vec<u8> {
    sibling(
        2,
        Change::GroupCallChanged(p::GroupCallChanged {
            group_call: Some(p::GroupCall {
                group_call_id,
                target: Some(ROOM_TARGET),
                creator_user_id: 42,
                revision: 5,
                settings: Some(Default::default()),
                created_at: Some(at(1)),
                state: Some(p::group_call::State::EndedAt(at(4))),
                participants_revision: 7,
                media_kind: 2,
                ..Default::default()
            }),
        }),
    )
}

#[tokio::test]
async fn only_same_call_withdrawal_or_terminal_state_vetoes_a_private_grant() {
    let (client, host, mut calls) = connected(None).await;
    for method in [
        c::JOIN_GROUP_CALL,
        c::RESTART_GROUP_CALL_CONNECTION,
        c::START_CALL_PRESENTATION,
    ] {
        let (request, receipt, _) = command(method);
        let unrelated = joined([withdrawn(18), receipt.clone(), terminal(18)]);
        assert_eq!(
            raw(&client, &mut calls, method, &request, unrelated)
                .await
                .unwrap(),
            receipt
        );
        for veto in [
            joined([withdrawn(17), receipt.clone()]),
            joined([receipt, terminal(17)]),
        ] {
            let result = exchange(
                &mut calls,
                method,
                &request,
                veto,
                typed(&client, method, &request),
            )
            .await;
            assert!(matches!(result, Err(TinkleError::Sync(_))), "{method}");
        }
    }
    // The same numeric ID on the other arm is a different call.
    let (request, grant) = presentation(false);
    let request = request.encode_to_vec();
    let method = c::START_CALL_PRESENTATION;
    let receipt = nested(grant);
    let other = joined([withdrawn(17), receipt.clone(), terminal(17)]);
    assert_eq!(
        raw(&client, &mut calls, method, &request, other)
            .await
            .unwrap(),
        receipt
    );
    let ended = sibling(
        2,
        Change::CallChanged(p::CallChanged {
            call: Some(p::Call {
                call_id: 17,
                caller_id: 42,
                callee_id: 73,
                revision: 4,
                requested_media: 2,
                profile: 1,
                created_at: Some(at(1)),
                state: Some(p::call::State::Ended(p::CallEnded {
                    ended_at: Some(at(4)),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        }),
    );
    let result = raw(
        &client,
        &mut calls,
        method,
        &request,
        joined([ended, receipt]),
    )
    .await;
    assert!(matches!(result, Err(TinkleError::Sync(_))));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn history_requires_an_exact_disjoint_ordered_partition_by_kind_and_id() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::DELETE_CALL_HISTORY;
    let [a, b, c, d] = HISTORY;
    let too_many: Vec<_> = (1..=101).map(CallId).collect();
    for request in [
        refs(1, &[a, b, a]),
        refs(1, &[CallId(0)]),
        refs(1, &[GroupCallId(-1)]),
        refs(1, &too_many),
        message(1, []),
        message(1, joined([scalar(1, 17), scalar(2, 17)])),
    ] {
        reject(&client, method, request).await;
    }
    assert!(calls.is_empty());
    let request = refs(1, &HISTORY);
    // Relative order is per list. The two fields can interleave around updates.
    let rest = joined([refs(1, &[a]), refs(2, &[d]), refs(1, &[c])]);
    let reordered = joined([refs(2, &[b]), rest.clone()]);
    let mixed = joined([
        refs(2, &[b]),
        sibling(3, Change::CallHistoryChanged(Default::default())),
        rest,
    ]);
    assert_eq!(
        raw(&client, &mut calls, method, &request, mixed)
            .await
            .unwrap(),
        reordered
    );
    for bad in [
        partition(&[a, c], &[b]),                 // missing
        partition(&[a, c], &[b, c, d]),           // overlap
        partition(&[a, a, c], &[b, d]),           // duplicate
        partition(&[a, c], &[b, GroupCallId(6)]), // wrong arm
        partition(&[a, c], &[b, CallId(9)]),      // foreign ID
        partition(&[c, a], &[b, d]),              // reordered deleted
        partition(&[a, c], &[d, b]),              // reordered unavailable
        joined([
            message(1, joined([scalar(2, 17), scalar(1, 17)])),
            partition(&[c], &[b, d]),
        ]),
    ] {
        bad_reply(&client, &mut calls, method, &request, bad).await;
    }
    for list in [&HISTORY[..], &too_many[..100]] {
        let request = refs(1, list);
        for result in [partition(list, &[]), partition(&[], list)] {
            assert_eq!(
                raw(&client, &mut calls, method, &request, result.clone())
                    .await
                    .unwrap(),
                result
            );
        }
    }
    client.close().await;
    host.close().await;
}

async fn take(
    calls: &mut Calls,
    work: &mut (impl std::future::Future + Unpin),
    method: &str,
    request: &[u8],
) -> oneshot::Sender<Outcome> {
    let (sent, reply) = tokio::select! {
        _ = work => panic!("missing {method}"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, method);
    assert_eq!(sent.payload, request);
    reply
}

#[tokio::test]
async fn leaving_a_recovered_generation_vetoes_older_grants_and_held_share_lists() {
    let (client, host, mut calls) = connected(None).await;
    let list = p::ListCallPresentationsRequest {
        call: Some(p::CallReference {
            kind: Some(GroupCallId(17)),
        }),
    }
    .encode_to_vec();
    let empty = p::ListCallPresentationsResponse {
        revision: 1,
        presentations: vec![],
    }
    .encode_to_vec();
    raw(
        &client,
        &mut calls,
        c::LIST_CALL_PRESENTATIONS,
        &list,
        empty.clone(),
    )
    .await
    .unwrap();
    for (method, generation) in [
        (c::JOIN_GROUP_CALL, 3),
        (c::RESTART_GROUP_CALL_CONNECTION, 9),
        (c::LIST_CALL_PRESENTATIONS, 9),
    ] {
        let (request, receipt) = if method == c::LIST_CALL_PRESENTATIONS {
            (list.clone(), empty.clone())
        } else {
            let (request, receipt, _) = command(method);
            (request, receipt)
        };
        let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
        let held = take(&mut calls, &mut work, method, &request).await;
        raw(
            &client,
            &mut calls,
            c::LEAVE_GROUP_CALL,
            &nested(session(generation)),
            vec![],
        )
        .await
        .unwrap();
        held.send(Outcome::Payload(receipt)).unwrap();
        assert!(matches!(work.await, Err(TinkleError::Sync(_))));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn presentation_stop_after_restart_and_restrictive_policy_supersede_admission() {
    let (client, host, mut calls) = connected(None).await;
    let (settings, _, _) = command(c::UPDATE_GROUP_CALL_SETTINGS);
    raw(
        &client,
        &mut calls,
        c::UPDATE_GROUP_CALL_SETTINGS,
        &settings,
        vec![],
    )
    .await
    .unwrap();
    for withdrawal in [
        c::UPDATE_GROUP_CALL_SETTINGS,
        c::LEAVE_GROUP_CALL,
        c::STOP_CALL_PRESENTATION,
    ] {
        let (request, grant) = presentation(true);
        let bytes = request.encode_to_vec();
        let mut start = Box::pin(client.call_raw(c::START_CALL_PRESENTATION, bytes.clone(), 3000));
        let held = take(&mut calls, &mut start, c::START_CALL_PRESENTATION, &bytes).await;
        if withdrawal == c::LEAVE_GROUP_CALL {
            raw(&client, &mut calls, withdrawal, &nested(session(9)), vec![])
                .await
                .unwrap();
        } else if withdrawal == c::UPDATE_GROUP_CALL_SETTINGS {
            raw(
                &client,
                &mut calls,
                c::UPDATE_GROUP_CALL_SETTINGS,
                &settings,
                vec![],
            )
            .await
            .unwrap();
        } else {
            let stop = p::StopCallPresentationRequest {
                endpoint: Some(p::CallPresentationEndpoint {
                    endpoint: Some(Endpoint::Group(session(9))),
                }),
                presentation_id: request.presentation_id,
            };
            raw(
                &client,
                &mut calls,
                c::STOP_CALL_PRESENTATION,
                &stop.encode_to_vec(),
                vec![],
            )
            .await
            .unwrap();
        }
        held.send(Outcome::Payload(nested(grant))).unwrap();
        assert!(matches!(start.await, Err(TinkleError::Sync(_))));
    }
    let (request, grant) = presentation(false);
    let voice = sibling(
        2,
        Change::CallChanged(p::CallChanged {
            call: Some(p::Call {
                call_id: 17,
                caller_id: 42,
                callee_id: 73,
                revision: 1,
                requested_media: 1,
                profile: 1,
                created_at: Some(at(1)),
                state: Some(p::call::State::Active(p::CallActive {
                    started_at: Some(at(2)),
                })),
                ..Default::default()
            }),
        }),
    );
    assert!(matches!(
        raw(
            &client,
            &mut calls,
            c::START_CALL_PRESENTATION,
            &request.encode_to_vec(),
            joined([voice, nested(grant)])
        )
        .await,
        Err(TinkleError::Sync(_))
    ));
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn only_the_original_participation_and_generation_can_lose_held_reports() {
    let (client, host, mut calls) = connected(None).await;
    let method = c::SET_GROUP_CALL_MEDIA_STATE;
    let bytes = report(1, &["audio"]);
    raw(&client, &mut calls, method, &bytes, vec![])
        .await
        .unwrap();
    for (selector, old, revoked) in [
        (
            c::LEAVE_GROUP_CALL,
            p::GroupCallSession {
                participant_id: 51,
                ..session(3)
            },
            false,
        ),
        (c::LEAVE_GROUP_CALL, session(2), false),
        (c::LEAVE_GROUP_CALL, session(3), true),
        (c::RESTART_GROUP_CALL_CONNECTION, session(3), true),
    ] {
        let mut prior = Box::pin(client.call_raw(method, bytes.clone(), 3000));
        let held = take(&mut calls, &mut prior, method, &bytes).await;
        let request = nested(old);
        let mut transition = Box::pin(client.call_raw(selector, request.clone(), 3000));
        let reply = take(&mut calls, &mut transition, selector, &request).await;
        if revoked {
            assert!(matches!(
                client.call_raw(method, bytes.clone(), 300).await,
                Err(TinkleError::Sync(_))
            ));
            let result = if selector == c::LEAVE_GROUP_CALL {
                vec![]
            } else {
                nested(connection())
            };
            reply.send(Outcome::Payload(result)).unwrap();
        } else {
            reply
                .send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::Aborted as i32,
                    message: String::new(),
                }))
                .unwrap();
        }
        assert_eq!(transition.await.is_ok(), revoked);
        held.send(Outcome::Payload(vec![])).unwrap();
        assert_eq!(prior.await.is_err(), revoked);
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn lifecycle_conflicts_are_not_identity_and_historical_invites_are_not_reissued() {
    use p::group_call::State;
    let (client, host, mut calls) = connected(None).await;
    let hint = |tag, state| {
        sibling(
            tag,
            Change::GroupCallChanged(p::GroupCallChanged {
                group_call: Some(p::GroupCall {
                    group_call_id: 17,
                    target: Some(ROOM_TARGET),
                    revision: 7,
                    creator_user_id: 42,
                    media_kind: 2,
                    created_at: Some(at(1)),
                    participants_revision: 1,
                    settings: Some(Default::default()),
                    state: Some(state),
                    ..Default::default()
                }),
            }),
        )
    };
    let immediate = p::CreateGroupCallRequest {
        scheduled_for: None,
        ..create()
    };
    for method in [
        c::CREATE_GROUP_CALL,
        c::JOIN_GROUP_CALL,
        c::RESTART_GROUP_CALL_CONNECTION,
        c::CANCEL_SCHEDULED_GROUP_CALL,
    ] {
        let (mut request, result, tag) = command(method);
        if method == c::CREATE_GROUP_CALL {
            request = immediate.encode_to_vec();
        }
        let state = if method == c::CANCEL_SCHEDULED_GROUP_CALL {
            State::StartedAt(at(2))
        } else {
            State::ScheduledFor(at(3))
        };
        bad_reply(
            &client,
            &mut calls,
            method,
            &request,
            joined([result, hint(tag, state)]),
        )
        .await;
    }
    let (request, ids, _) = command(c::INVITE_GROUP_CALL_PARTICIPANTS);
    let historical = joined([terminal(17), ids.clone()]);
    assert_eq!(
        raw(
            &client,
            &mut calls,
            c::INVITE_GROUP_CALL_PARTICIPANTS,
            &request,
            historical
        )
        .await
        .unwrap(),
        ids
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn independent_visibility_loss_and_direct_end_veto_pending_presentations() {
    let (client, host, mut calls) = connected(None).await;
    let warm = scalar(1, 18);
    raw(
        &client,
        &mut calls,
        c::SET_GROUP_CALL_START_REMINDER,
        &warm,
        vec![],
    )
    .await
    .unwrap();
    for group in [true, false] {
        let (mut request, mut grant) = presentation(group);
        // No first-use dial window on a retained, live presentation ID.
        request.presentation_id = key(1);
        grant.presentation_id = request.presentation_id.clone();
        let bytes = request.encode_to_vec();
        let mut start = Box::pin(client.call_raw(c::START_CALL_PRESENTATION, bytes.clone(), 3000));
        let held = take(&mut calls, &mut start, c::START_CALL_PRESENTATION, &bytes).await;
        if group {
            let changed = sibling(
                1,
                Change::CallPresentationChanged(p::CallPresentationChanged {
                    call: grant.call,
                    revision: 9,
                }),
            );
            raw(
                &client,
                &mut calls,
                c::SET_GROUP_CALL_START_REMINDER,
                &warm,
                changed,
            )
            .await
            .unwrap();
        } else {
            raw(&client, &mut calls, c::END_CALL, &scalar(1, 17), vec![])
                .await
                .unwrap();
        }
        held.send(Outcome::Payload(nested(grant))).unwrap();
        assert!(matches!(start.await, Err(TinkleError::Sync(_))));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn history_read_cannot_reinsert_rows_after_a_delete_even_without_a_hint() {
    let (client, host, mut calls) = connected(None).await;
    let api = client.calls();
    let request = p::ListCallHistoryRequest {
        page_size: Some(2),
        page_token: None,
    };
    let row = p::CallHistoryEntry {
        call: Some(p::CallReference {
            kind: Some(CallId(17)),
        }),
        target: Some(p::Target {
            kind: Some(p::target::Kind::UserId(73)),
        }),
        direction: 1,
        media_kind: 1,
        created_at: Some(at(2)),
        ended: Some(p::CallEnded {
            ended_at: Some(at(5)),
            ..Default::default()
        }),
    };
    let page = p::ListCallHistoryResponse {
        entries: vec![row],
        next_page_token: Some("next".into()),
    }
    .encode_to_vec();
    let get = || async {
        Ok(api
            .list_call_history(request.clone())
            .await?
            .encode_to_vec())
    };
    let bytes = request.encode_to_vec();
    assert_eq!(
        exchange(
            &mut calls,
            c::LIST_CALL_HISTORY,
            &bytes,
            page.clone(),
            get()
        )
        .await
        .unwrap(),
        page
    );
    for bad in [
        p::CallHistoryEntry {
            target: TARGET,
            ..row
        },
        p::CallHistoryEntry {
            created_at: Some(at(6)),
            ..row
        },
    ] {
        assert!(
            exchange(&mut calls, c::LIST_CALL_HISTORY, &bytes, nested(bad), get())
                .await
                .is_err()
        );
    }
    let mut read = Box::pin(get());
    let held = take(&mut calls, &mut read, c::LIST_CALL_HISTORY, &bytes).await;
    let delete = refs(1, &[CallId(17)]);
    let mut write = Box::pin(client.call_raw(c::DELETE_CALL_HISTORY, delete.clone(), 3000));
    let reply = take(&mut calls, &mut write, c::DELETE_CALL_HISTORY, &delete).await;
    assert!(matches!(get().await, Err(TinkleError::Sync(_))));
    reply.send(Outcome::Payload(delete.clone())).unwrap();
    assert_eq!(write.await.unwrap(), delete);
    held.send(Outcome::Payload(page)).unwrap();
    assert!(matches!(read.await, Err(TinkleError::Sync(_))));
    assert!(
        exchange(&mut calls, c::LIST_CALL_HISTORY, &bytes, vec![], get())
            .await
            .unwrap()
            .is_empty()
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn stopped_presentation_rejects_held_admission_and_does_not_resume_capture() {
    let (client, host, mut calls) = connected(None).await;
    let api = client.calls();
    let (start, grant) = presentation(true);
    let request = p::ListCallPresentationsRequest { call: grant.call };
    let read = || async { Ok(api.list_call_presentations(request).await?.encode_to_vec()) };
    let snapshot = |rows| {
        p::ListCallPresentationsResponse {
            presentations: rows,
            revision: 3,
        }
        .encode_to_vec()
    };
    let page = snapshot(vec![grant.clone()]);
    assert_eq!(
        exchange(
            &mut calls,
            c::LIST_CALL_PRESENTATIONS,
            &request.encode_to_vec(),
            page.clone(),
            read()
        )
        .await
        .unwrap(),
        page
    );
    let wrong = p::CallPresentation {
        call: Some(p::CallReference {
            kind: Some(CallId(17)),
        }),
        ..grant.clone()
    };
    for bad in [vec![wrong], vec![grant.clone(), grant.clone()]] {
        assert!(exchange(
            &mut calls,
            c::LIST_CALL_PRESENTATIONS,
            &request.encode_to_vec(),
            snapshot(bad),
            read()
        )
        .await
        .is_err());
    }
    let bytes = start.encode_to_vec();
    let mut admission = Box::pin(api.start_call_presentation(start));
    let held = take(
        &mut calls,
        &mut admission,
        c::START_CALL_PRESENTATION,
        &bytes,
    )
    .await;
    raw(
        &client,
        &mut calls,
        c::STOP_CALL_PRESENTATION,
        &bytes,
        vec![],
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(nested(grant))).unwrap();
    assert!(matches!(admission.await, Err(TinkleError::Sync(_))));
    let empty = snapshot(vec![]);
    assert_eq!(
        exchange(
            &mut calls,
            c::LIST_CALL_PRESENTATIONS,
            &request.encode_to_vec(),
            empty.clone(),
            read()
        )
        .await
        .unwrap(),
        empty
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn access_loss_on_a_different_reply_invalidates_only_the_selected_call() {
    let (client, host, mut calls) = connected(None).await;
    let (method, payload) = (c::SET_GROUP_CALL_START_REMINDER, scalar(1, 18));
    raw(&client, &mut calls, method, &payload, vec![])
        .await
        .unwrap();
    let req = report(1, &["a"]);
    for (id, ok) in [(18, true), (17, false)] {
        let mut work = Box::pin(client.call_raw(c::SET_GROUP_CALL_MEDIA_STATE, req.clone(), 3000));
        let held = take(&mut calls, &mut work, c::SET_GROUP_CALL_MEDIA_STATE, &req).await;
        let lost = sibling(
            1,
            Change::GroupCallAccessChanged(p::GroupCallAccessChanged { group_call_id: id }),
        );
        let malformed = joined([lost, scalar(99, 1)]);
        assert!(raw(&client, &mut calls, method, &payload, malformed)
            .await
            .is_err());
        held.send(Outcome::Payload(vec![])).unwrap();
        assert_eq!(work.await.is_ok(), ok);
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn precancel_refusal_and_lost_replies_do_not_replay_any_command() {
    for method in METHODS {
        let (client, host, mut calls) = connected(None).await;
        let (request, _, _) = command(method);
        let before = crate::CancelToken::new();
        before.cancel();
        let work = client.call_raw_cancellable(method, request.clone(), 3000, &before);
        assert_eq!(work.await.unwrap_err().code(), crate::ErrorCode::Cancelled);
        assert!(calls.is_empty());

        let mut denied = Box::pin(typed(&client, method, &request));
        let reply = take(&mut calls, &mut denied, method, &request).await;
        reply
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::Aborted as i32,
                message: "private".into(),
            }))
            .unwrap();
        let error = tokio::time::timeout(WAIT, denied)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), crate::ErrorCode::Aborted);
        assert!(!error.is_unknown_outcome());
        assert!(!error.to_string().contains("private"));
        assert!(calls.is_empty());

        let mut lost = Box::pin(client.call_raw(method, request.clone(), 3000));
        let _held = take(&mut calls, &mut lost, method, &request).await;
        host.suspend();
        let error = tokio::time::timeout(WAIT, lost).await.unwrap().unwrap_err();
        assert!(error.is_unknown_outcome(), "{method}");
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn held_results_cannot_cross_logout_or_clear_the_replacement_owners_cache() {
    for method in METHODS {
        let (request, receipt, tag) = command(method);
        for logout in [false, true] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let mut work = Box::pin(typed(&client, method, &request));
            let reply = take(&mut calls, &mut work, method, &request).await;
            if logout {
                client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
            } else {
                db.clear_principal(OWNER).unwrap();
            }
            let seed =
                crate::cache_projector::project_message_to_ops(ROOM, &body(rpc::SEND_MESSAGE, 0))
                    .unwrap();
            let generation = db.capture_message_scope(OWNER, ROOM).unwrap().generation();
            db.apply_journal_page_fenced(OWNER, ROOM, &seed, 21, generation)
                .unwrap();
            let _ = reply.send(Outcome::Payload(joined([
                receipt.clone(),
                removal(tag, 100),
            ])));
            assert!(
                tokio::time::timeout(WAIT, work).await.unwrap().is_err(),
                "{method}"
            );
            assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [100]);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn interrupted_settlement_preserves_independent_withdrawals_after_reopen() {
    for method in METHODS {
        tokio::time::timeout(
            WAIT,
            sticker_command_tests::interrupted(method, command(method).0),
        )
        .await
        .unwrap();
    }
}
