use super::*;
use std::collections::{BTreeSet, HashMap};

#[test]
fn every_pinned_user_carrier_has_an_explicit_owner_or_exception() {
    use prost_types::DescriptorProto;
    fn collect<'a>(
        prefix: &str,
        values: &'a [DescriptorProto],
        defs: &mut HashMap<String, &'a DescriptorProto>,
    ) {
        for value in values {
            let name = format!("{prefix}.{}", value.name.as_deref().unwrap());
            defs.insert(name.clone(), value);
            collect(&name, &value.nested_type, defs);
        }
    }
    fn carries(
        name: &str,
        defs: &HashMap<String, &DescriptorProto>,
        seen: &mut HashSet<String>,
    ) -> bool {
        if name == ".tinkle.v1.User" {
            return true;
        }
        if !seen.insert(name.into()) {
            return false;
        }
        defs.get(name).is_some_and(|value| {
            value.field.iter().any(|field| {
                field
                    .type_name
                    .as_deref()
                    .is_some_and(|ty| carries(ty, defs, seen))
            })
        })
    }
    let descriptor = prost_types::FileDescriptorSet::decode(p::FILE_DESCRIPTOR_SET).unwrap();
    let mut defs = HashMap::new();
    for file in &descriptor.file {
        collect(
            &format!(".{}", file.package.as_deref().unwrap()),
            &file.message_type,
            &mut defs,
        );
    }
    let existing = BTreeSet::from([m::GET_DIALOGS, m::GET_HISTORY, m::GET_MESSAGES]);
    let exceptions = BTreeSet::from([
        tinkle_sdk_schema::methods::usersservice::GET_USERS,
        tinkle_sdk_schema::methods::authservice::SIGN_IN,
        tinkle_sdk_schema::methods::authservice::SIGN_IN_BOT,
        tinkle_sdk_schema::methods::helpservice::GET_USER_INFO,
        tinkle_sdk_schema::methods::helpservice::EDIT_USER_INFO,
    ]);
    let mut ordinary = 0;
    let mut exceptional = BTreeSet::new();
    for method in tinkle_sdk_schema::methods::RPC_INVENTORY {
        if !carries(method.output_type, &defs, &mut HashSet::new()) {
            continue;
        }
        if exceptions.contains(method.path) {
            assert!(!owns(method.path));
            exceptional.insert(method.path);
        } else {
            assert!(
                owns(method.path) || existing.contains(method.path),
                "unclassified {}",
                method.path
            );
            ordinary += 1;
        }
    }
    assert_eq!(ordinary, 24); // 20 direct message sidecars and four nested channel carriers.
    assert_eq!(exceptional, exceptions);
    assert!(owns(m::GET_CHAT_DETAILS) && owns(m::GET_ROOM_MEMBERS)); // IDs only; no User.
}

#[test]
fn nested_wire_identity_budget_and_selectors_fail_closed_without_using_roles() {
    let user = p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            name: Some("peer".into()),
            ..Default::default()
        })),
    };
    let participant = p::GetParticipantResponse {
        participant: Some(p::ChannelParticipant {
            user: Some(user),
            rank: "staff".into(),
            role: 999,
            ..Default::default()
        }),
    }
    .encode_to_vec();
    // An unknown role never supplies profile authority and is never copied into it.
    assert!(exact_users(c::GET_PARTICIPANT, &participant).is_ok());
    let rows = related(c::GET_PARTICIPANT, &participant).unwrap();
    assert!(bound(
        c::GET_PARTICIPANT,
        &p::GetParticipantRequest {
            channel_id: 5,
            user_id: 7
        }
        .encode_to_vec(),
        &rows
    ));
    assert!(!bound(
        c::GET_PARTICIPANT,
        &p::GetParticipantRequest {
            channel_id: 5,
            user_id: 8
        }
        .encode_to_vec(),
        &rows
    ));
    let duplicate = [participant.clone(), participant].concat();
    assert!(exact_users(c::GET_PARTICIPANT, &duplicate).is_err());
    assert!(budget(&[0x12, 0].repeat(4097)).is_err());
    assert!(exact_users(m::SEND_VOTE, &[0x12, 0].repeat(513)).is_err());
}

#[test]
fn chat_invite_sidecars_require_selected_users_and_missing_invitees() {
    let create = p::CreateChatRequest {
        title: "group".into(),
        user_ids: vec![7, 8, 9],
        ..Default::default()
    }
    .encode_to_vec();
    let add = p::AddChatParticipantRequest {
        chat_id: 5,
        user_id: 7,
        ..Default::default()
    }
    .encode_to_vec();
    for (method, request) in [(m::CREATE_CHAT, create), (m::ADD_CHAT_PARTICIPANT, add)] {
        let creating = method == m::CREATE_CHAT;
        for (users, missing, authorized) in [
            (&[7, 5][..], &[][..], false),
            (&[7], &[5], false),
            (&[7], &[7], false),
            (&[7], &[], true),
            (&[], &[7], true),
            (&[8], &[9], creating),
        ] {
            let users = users
                .iter()
                .map(|&id| p::User {
                    user_type: Some(p::user::UserType::Data(p::user::UserData {
                        id,
                        ..Default::default()
                    })),
                })
                .collect();
            let missing: Vec<_> = missing
                .iter()
                .map(|&user_id| p::MissingInvitee {
                    user_id,
                    ..Default::default()
                })
                .collect();
            let bytes = if creating {
                p::CreateChatResponse {
                    chat: Some(p::Chat {
                        owner_id: 5,
                        ..Default::default()
                    }),
                    users,
                    missing,
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                p::AddChatParticipantResponse {
                    users,
                    missing,
                    ..Default::default()
                }
                .encode_to_vec()
            };
            exact_users(method, &bytes).unwrap();
            let rows = related(method, &bytes).unwrap();
            assert_eq!(bound(method, &request, &rows), authorized, "{method}");
            if authorized {
                assert!(!bound(method, &[0], &rows), "{method}: malformed request");
            }
        }
    }
}
