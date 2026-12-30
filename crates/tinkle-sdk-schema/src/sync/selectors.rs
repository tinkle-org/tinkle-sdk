//! Inspect the original fields: decoding merges singular messages and picks the
//! last oneof case. Neither is safe evidence for routing a live notification.
use super::SyncError;
use crate::proto::{MessageChanged, ReactionEffect};
use crate::wire::{descriptor, wire_type, MAX_DEPTH, MAX_FIELDS, MAX_MESSAGE_BYTES};
use prost::encoding::{decode_key, decode_varint, skip_field, WireType};
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use std::collections::HashSet;

fn invalid() -> SyncError {
    SyncError::Malformed("invalid live notification selector".into())
}

pub(super) enum Shape {
    Any,
    Update,
    Leaf(&'static str),
}

const MARKER: &str = ".tinkle.v1.MessageChanged";
const EFFECT: &str = ".tinkle.v1.ReactionEffect";

fn body<'a>(wire: &mut &'a [u8]) -> Result<&'a [u8], SyncError> {
    let size = decode_varint(wire).map_err(|_| invalid())?;
    let len = usize::try_from(size).map_err(|_| invalid())?;
    let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
    *wire = rest;
    Ok(body)
}

/// Validate original selectors without assuming field order or serializing the decoded value.
pub(super) fn check(shape: Shape, mut wire: &[u8]) -> Result<(), SyncError> {
    let mut remaining = MAX_FIELDS;
    match shape {
        Shape::Any => {
            // Any is transport-independent and need not be in the application descriptor set.
            let mut seen = 0;
            while !wire.is_empty() {
                remaining = remaining.checked_sub(1).ok_or_else(invalid)?;
                let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
                if matches!(tag, 1 | 2) {
                    if kind != WireType::LengthDelimited || seen & tag != 0 {
                        return Err(invalid());
                    }
                    seen |= tag;
                }
                skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
            }
            Ok(())
        }
        Shape::Update => checked_update_marker(wire).map(|_| ()),
        Shape::Leaf(_) if wire.len() > MAX_MESSAGE_BYTES => Err(invalid()),
        Shape::Leaf(name) => message(name, wire, 0, &mut remaining),
    }
}

/// A future change remains opaque but still occupies the only oneof slot. Return
/// the original marker when present so live decoding can isolate its presentation.
pub(super) fn checked_update_marker(mut wire: &[u8]) -> Result<Option<&[u8]>, SyncError> {
    if wire.len() > MAX_MESSAGE_BYTES {
        return Err(invalid());
    }
    let (tag, WireType::LengthDelimited) = decode_key(&mut wire).map_err(|_| invalid())? else {
        return Err(invalid());
    };
    let value = body(&mut wire)?;
    if !wire.is_empty() {
        return Err(invalid());
    }
    let update = descriptor(".tinkle.v1.Update").map_err(|_| invalid())?;
    let Some(change) = update.field.iter().find(|f| f.number() == tag as i32) else {
        return Ok(None);
    };
    check(Shape::Leaf(change.type_name()), value)?;
    Ok((change.type_name() == MARKER).then_some(value))
}

/// Decode an already checked marker without ever merging presentation into it.
/// Only a single, independently valid effect may be attached to the result.
pub(super) fn decode_marker(mut wire: &[u8]) -> Result<MessageChanged, SyncError> {
    let effect_tag = descriptor(MARKER)
        .map_err(|_| invalid())?
        .field
        .iter()
        .find(|f| f.type_name() == EFFECT)
        .ok_or_else(invalid)?
        .number() as u32;
    let mut marker = MessageChanged::default();
    let mut effect = None;
    let mut ambiguous = false;
    while !wire.is_empty() {
        let start = wire;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag == effect_tag && kind == WireType::LengthDelimited && effect.is_none() {
            effect = Some(body(&mut wire)?);
            continue;
        }
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        if tag == effect_tag {
            ambiguous = true;
        } else {
            marker
                .merge(&start[..start.len() - wire.len()])
                .map_err(|_| invalid())?;
        }
    }
    if !ambiguous
        && marker.change_kind == super::TargetChangeKind::Reaction as i32
        && !marker.body_invalidated
    {
        marker.reaction_effect = effect.and_then(|bytes| {
            check(Shape::Leaf(EFFECT), bytes).ok()?;
            ReactionEffect::decode(bytes)
                .ok()
                .filter(super::valid_reaction_effect)
        });
    }
    Ok(marker)
}

/// Validate a numeric value before prost can truncate a varint or coerce a boolean.
fn scalar(ty: Type, wire: &mut &[u8], removal_scope: bool) -> Result<(), SyncError> {
    let width = match wire_type(ty) {
        WireType::ThirtyTwoBit => 4,
        WireType::SixtyFourBit => 8,
        WireType::Varint => {
            let n = decode_varint(wire).map_err(|_| invalid())?;
            let valid = match ty {
                Type::Bool => n <= 1,
                Type::Enum if removal_scope => n <= i32::MAX as u64,
                Type::Int32 | Type::Enum => n == n as i32 as u64,
                Type::Uint32 | Type::Sint32 => n <= u64::from(u32::MAX),
                _ => true,
            };
            return valid.then_some(()).ok_or_else(invalid);
        }
        _ => return Err(invalid()),
    };
    *wire = wire.get(width..).ok_or_else(invalid)?;
    Ok(())
}

/// One shared work budget includes unknown fields and individual packed values.
fn message(
    name: &str,
    mut wire: &[u8],
    depth: usize,
    remaining: &mut usize,
) -> Result<(), SyncError> {
    if depth > MAX_DEPTH {
        return Err(invalid());
    }
    // Live activity has its own exact decoder.
    if matches!(
        name,
        ".tinkle.v1.TypingChanged" | ".tinkle.v1.RoomOnlineCountChanged"
    ) {
        return Ok(());
    }
    let desc = descriptor(name).map_err(|_| invalid())?;
    if desc.field.is_empty() {
        return wire.is_empty().then_some(()).ok_or_else(invalid);
    }
    let target = matches!(
        name,
        ".tinkle.v1.Target" | ".tinkle.v1.RoomQueryTarget" | ".tinkle.v1.CallReference"
    );
    if target && wire.is_empty() {
        return Err(invalid());
    }
    let closed = target
        || matches!(
            name,
            ".tinkle.v1.MessageRemoval"
                | ".tinkle.v1.MessagesRemoved"
                | ".tinkle.v1.DialogRemoved"
                | ".tinkle.v1.ConversationAccessChanged"
        );
    // Notification scopes above the domain limit require a full settings read,
    // not rejection of the independently valid preference receipt.
    let mut list_budget = match name {
        EFFECT => 8,
        ".tinkle.v1.MessagePinsChanged"
        | ".tinkle.v1.ScheduledMessagesChanged"
        | ".tinkle.v1.ChatMembersChanged"
        | ".tinkle.v1.MessagesRemoved" => super::MAX_MESSAGE_IDS_PER_REQUEST,
        _ => MAX_FIELDS,
    };
    let mut seen = HashSet::new();
    let mut oneofs = HashSet::new();
    while !wire.is_empty() {
        *remaining = remaining.checked_sub(1).ok_or_else(invalid)?;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        let Some(field) = desc.field.iter().find(|f| f.number() == tag as i32) else {
            if closed {
                return Err(invalid());
            }
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
            continue;
        };
        // Optional presentation is checked independently and cannot veto reconciliation.
        if field.type_name() == EFFECT {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
            continue;
        }
        let ty = field.r#type();
        let expected = wire_type(ty);
        let repeated = field.label() == Label::Repeated;
        let removal = name == ".tinkle.v1.MessageRemoval";
        if repeated && kind == WireType::LengthDelimited && expected != kind {
            let mut packed = body(&mut wire)?;
            while !packed.is_empty() {
                *remaining = remaining.checked_sub(1).ok_or_else(invalid)?;
                list_budget = list_budget.checked_sub(1).ok_or_else(invalid)?;
                scalar(ty, &mut packed, removal)?;
            }
            continue;
        }
        if kind != expected {
            return Err(invalid());
        }
        if repeated {
            list_budget = list_budget.checked_sub(1).ok_or_else(invalid)?;
        } else if !seen.insert(tag) || field.oneof_index.is_some_and(|i| !oneofs.insert(i)) {
            return Err(invalid());
        }
        match ty {
            Type::Message => message(field.type_name(), body(&mut wire)?, depth + 1, remaining)?,
            Type::String | Type::Bytes => {
                body(&mut wire)?;
            }
            _ => scalar(ty, &mut wire, removal)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::proto::{self as p, update::Change};
    use crate::sync::{
        notification, validate_update_selectors, Notification, SyncError, CALL_UPDATE_URL,
        DIALOG_UPDATE_URL,
    };
    use prost::{encoding::encode_varint, Message};
    use prost_types::Any;

    fn any(url: &str, value: &[u8]) -> Vec<u8> {
        Any {
            type_url: url.into(),
            value: value.to_vec(),
        }
        .encode_to_vec()
    }

    fn frame(tag: u32, body: &[u8]) -> Vec<u8> {
        let mut wire = Vec::new();
        encode_varint(u64::from(tag) * 8 + 2, &mut wire);
        encode_varint(body.len() as u64, &mut wire);
        wire.extend_from_slice(body);
        wire
    }

    fn bindings(tag: u32, name: &str, body: &[u8]) -> impl Iterator<Item = Vec<u8>> {
        let wrapped = any(DIALOG_UPDATE_URL, &frame(tag, body));
        let leaf = any(&format!("type.googleapis.com/tinkle.v1.{name}"), body);
        let wrapped_only = matches!(tag, 10 | 11);
        if wrapped_only {
            assert!(
                matches!(notification(&leaf), Ok(Notification::Hint)),
                "{name}"
            );
        }
        std::iter::once(wrapped).chain((!wrapped_only).then_some(leaf))
    }

    fn reject(tag: u32, name: &str, body: &[u8]) {
        assert!(
            validate_update_selectors(&frame(tag, body)).is_err(),
            "{name}"
        );
        for wire in bindings(tag, name, body) {
            assert!(
                matches!(notification(&wire), Err(SyncError::Malformed(_))),
                "{name}: {wire:?}"
            );
        }
    }

    #[test]
    fn publication_media_and_entities_use_their_own_cardinality_and_widths() {
        let photo = frame(3, &[8, 1, 18, 0]);
        let video = frame(3, &[8, 2, 26, 0]);
        let caption = frame(4, &[18, 2, 16, 0, 18, 2, 16, 1]);
        let publication = |tag, fields: &[u8]| frame(tag, &frame(1, fields));
        let daily = publication(67, &[&photo[..], &caption].concat());
        let post = publication(71, &[&photo[..], &video, &caption].concat());
        for valid in [daily, post] {
            validate_update_selectors(&valid).unwrap();
            assert!(notification(&any(DIALOG_UPDATE_URL, &valid)).is_ok());
        }
        let two_media = [&photo[..], &video].concat();
        assert!(validate_update_selectors(&publication(67, &two_media)).is_err());
        let overflow = [16, 129, 128, 128, 128, 16];
        for invalid in [
            frame(3, &[18, 0, 26, 0]),            // two SocialMedia kinds
            frame(3, &frame(5, &overflow)),       // Thumbnail.width (uint32)
            frame(4, &frame(2, &overflow)),       // Entity.offset (int32)
            frame(4, &frame(2, &[16, 1, 16, 2])), // same entity, repeated offset
            frame(4, &frame(2, &[18, 0])),        // wrong wire type
        ] {
            for tag in [67, 71] {
                assert!(validate_update_selectors(&publication(tag, &invalid)).is_err());
            }
        }
    }

    #[test]
    fn work_budget_spans_repeated_children_and_packed_values() {
        let ids = frame(2, &vec![1; super::MAX_FIELDS / 2]);
        let audience = frame(5, &ids.repeat(2));
        assert!(validate_update_selectors(&frame(71, &frame(1, &audience))).is_err());
        let oversized = frame(999, &vec![0; super::MAX_MESSAGE_BYTES]);
        assert!(validate_update_selectors(&oversized).is_err());
        assert!(validate_update_selectors(&frame(999, &[0xff])).is_ok());
    }

    #[test]
    fn invalid_effect_is_dropped_without_rejecting_the_marker() {
        let mut marker = vec![10, 2, 8, 7, 16, 1, 24, 3, 32, 5];
        marker.extend(frame(5, &[16, 1, 16, 2]));
        validate_update_selectors(&frame(12, &marker)).unwrap();
        let wire = any("type.googleapis.com/tinkle.v1.MessageChanged", &marker);
        let Notification::MessageChanged(hint) = notification(&wire).unwrap() else {
            panic!("lost marker");
        };
        assert_eq!(hint.body_revision, 3);
        assert!(hint.reaction_effect.is_none());
    }

    #[test]
    fn ambiguous_effects_never_survive_marker_decode() {
        use std::time::{Duration, SystemTime};

        let effect = p::ReactionEffect {
            actor_id: 42,
            operation_id: "11111111-1111-4111-8111-111111111111".into(),
            expires_at: Some((SystemTime::now() + Duration::from_secs(4)).into()),
            reactions: vec![p::Reaction {
                emoticon: "x".into(),
                ..Default::default()
            }],
        };
        let bytes = effect.encode_to_vec();
        let marker = [10, 2, 8, 7, 16, 1, 24, 3, 32, 5];
        let mut expected = p::MessageChanged::decode(&marker[..]).unwrap();
        let assert_marker = |presentation: Vec<u8>, expected: &p::MessageChanged| {
            // The reconciliation fields after the effect must survive as well.
            let raw = [presentation.as_slice(), &marker].concat();
            validate_update_selectors(&frame(12, &raw)).unwrap();
            for wire in bindings(12, "MessageChanged", &raw) {
                let hint = match notification(&wire).unwrap() {
                    Notification::MessageChanged(hint) => hint,
                    Notification::DialogUpdate(update) => match update.change {
                        Some(Change::MessageChanged(hint)) => hint,
                        _ => panic!("lost wrapped marker"),
                    },
                    _ => panic!("lost marker"),
                };
                assert_eq!(&hint, expected);
            }
        };
        let other_id = frame(1, b"22222222-2222-4222-8222-222222222222");
        for bad in [
            frame(5, &[&bytes[..], &[16, 43]].concat()),
            frame(5, &[&bytes[..], &other_id].concat()),
            [frame(5, &bytes), frame(5, &[])].concat(),
            frame(5, &[0xff]),
            frame(5, &[10, 1, 0xff]),
            frame(5, &[&bytes[..], &[26, 0]].concat()),
            frame(
                5,
                &[&bytes[..], &[34, 6, 10, 1, b'y', 10, 1, b'z']].concat(),
            ),
            [frame(5, &bytes), vec![40, 1]].concat(),
        ] {
            assert_marker(bad, &expected);
        }
        expected.reaction_effect = Some(effect);
        assert_marker(frame(5, &bytes), &expected);
    }

    #[test]
    fn live_targets_are_single_before_message_and_oneof_merge() {
        for (tag, name) in [
            (4, "HistoryChanged"),
            (5, "MessageAccepted"),
            (6, "MessagePinsChanged"),
            (9, "ThreadChanged"),
            (10, "ScheduledMessagesChanged"),
            (12, "MessageChanged"),
            (13, "SendStatusChanged"),
            (14, "DialogChanged"),
            (15, "DialogRemoved"),
            (16, "ReadStateChanged"),
            (17, "DraftChanged"),
            (18, "UnreadMentionsChanged"),
            (19, "UnreadReactionsChanged"),
            (27, "ConversationAccessChanged"),
        ] {
            reject(tag, name, &[10, 2, 8, 7, 10, 2, 8, 7]);
            reject(tag, name, &[10, 4, 8, 7, 16, 7]);
            reject(tag, name, &[10, 4, 16, 7, 16, 8]);
            reject(tag, name, &[10, 2, 24, 7]);
            reject(tag, name, &[10, 0]);
            reject(tag, name, &[8, 1]);
        }
    }

    #[test]
    fn room_and_bot_leaves_preserve_the_same_selectors_as_the_dialog_envelope() {
        let chat = frame(1, &[8, 7, 40, 1]);
        let mut commands = vec![8, 72];
        commands.extend(frame(2, &frame(1, &[])));
        for (tag, name, body) in [
            (20, "ChatAdded", chat.as_slice()),
            (21, "ChatChanged", &[8, 7]),
            (22, "ChatRemoved", &[8, 7]),
            (23, "ChatMembersChanged", &[8, 7, 16, 42]),
            (24, "ChatMemberPermissionsChanged", &[8, 7, 16, 42]),
            (25, "ChatSettingsChanged", &[8, 7]),
            (26, "JoinRequestsChanged", &[8, 7]),
            (48, "BotCommandsChanged", commands.as_slice()),
            (49, "BotLaunchTargetChanged", &[8, 72, 16, 0]),
            (50, "BotChanged", &[8, 72]),
            (50, "BotChanged", &[8, 72, 18, 0]),
            (51, "BotPermissionsChanged", &[8, 72]),
        ] {
            let expected = p::Update::decode(frame(tag, body).as_slice()).unwrap();
            assert!(expected.change.is_some());
            for wire in bindings(tag, name, body) {
                let Notification::DialogUpdate(actual) = notification(&wire).unwrap() else {
                    panic!("missing {name}");
                };
                assert_eq!(*actual, expected);
            }
        }
    }

    #[test]
    fn live_singular_fields_cannot_be_overwritten_or_split() {
        for (tag, name, fields) in [
            (5, "MessageAccepted", &[16, 24][..]),
            (6, "MessagePinsChanged", &[16]),
            (9, "ThreadChanged", &[16]),
            (12, "MessageChanged", &[16, 24, 32, 48, 56]),
            (13, "SendStatusChanged", &[16, 24]),
            (16, "ReadStateChanged", &[16, 24, 32, 40]),
            (17, "DraftChanged", &[16, 24, 34]),
            (18, "UnreadMentionsChanged", &[16]),
            (19, "UnreadReactionsChanged", &[16]),
            (20, "ChatAdded", &[10]),
            (21, "ChatChanged", &[8]),
            (22, "ChatRemoved", &[8]),
            (23, "ChatMembersChanged", &[8]),
            (24, "ChatMemberPermissionsChanged", &[8, 16]),
            (25, "ChatSettingsChanged", &[8]),
            (26, "JoinRequestsChanged", &[8]),
            (28, "UserChanged", &[8]),
            (30, "PeerBlockChanged", &[8, 16]),
            (31, "PrivacyChanged", &[8]),
            (34, "ProfilePhotosChanged", &[8]),
            (35, "SessionChanged", &[10]),
            (41, "ChatPhotoUpdateChanged", &[8, 16, 24]),
            (42, "ChannelPhotoUpdateChanged", &[8, 18, 24]),
            (43, "ProfilePhotoUpdateChanged", &[10, 16]),
            (44, "AssetChangeChanged", &[10, 16, 24]),
            (45, "ChatPhotoRepresentationChanged", &[8, 16, 24, 32]),
            (46, "ProfilePhotoRepresentationChanged", &[8, 16, 24, 32]),
            (47, "StickerAssetRepresentationChanged", &[10, 16, 24]),
            (48, "BotCommandsChanged", &[8, 18, 26]),
            (49, "BotLaunchTargetChanged", &[8, 16]),
            (50, "BotChanged", &[8, 18]),
            (51, "BotPermissionsChanged", &[8]),
        ] {
            for &key in fields {
                reject(tag, name, &[key, 0, key, 0]);
            }
        }
        reject(20, "ChatAdded", &frame(1, &[8, 5, 8, 6, 40, 1]));
        reject(20, "ChatAdded", &frame(1, &[8, 5, 40, 1, 40, 2]));
        reject(17, "DraftChanged", &frame(4, &[24, 1, 24, 2]));
        reject(
            47,
            "StickerAssetRepresentationChanged",
            &[10, 2, 8, 7, 10, 2, 16, 1, 16, 9, 24, 1],
        );
    }

    #[test]
    fn live_width_checks_prevent_truncation_but_preserve_full_width_keys() {
        let wide = [129, 128, 128, 128, 16]; // 2^32 + 1
        let scalar = |key| [&[key][..], &wide].concat();
        reject(1, "MessageAdded", &frame(1, &scalar(104)));
        reject(12, "MessageChanged", &scalar(32));
        reject(12, "MessageChanged", &[48, 2]);
        reject(16, "ReadStateChanged", &scalar(16));
        reject(16, "ReadStateChanged", &scalar(40));
        reject(20, "ChatAdded", &frame(1, &scalar(40)));
        reject(30, "PeerBlockChanged", &[8, 3, 16, 2]);
        reject(31, "PrivacyChanged", &scalar(8));
        reject(32, "NotificationSettingsChanged", &scalar(8));
        reject(32, "NotificationSettingsChanged", &frame(1, &wide));
        reject(32, "NotificationSettingsChanged", &[10, 1, 128, 8, 1]);
        let mut status = vec![24];
        encode_varint(u64::MAX, &mut status);
        status.push(16);
        encode_varint(u64::MAX, &mut status);
        status.extend([10, 2, 8, 7]);
        for wire in bindings(13, "SendStatusChanged", &status) {
            assert!(notification(&wire).is_ok());
        }
    }

    #[test]
    fn live_lists_count_elements_across_mixed_segments() {
        for (tag, name, field, limit, prefix) in [
            (6, "MessagePinsChanged", 3, 100, &[10, 2, 8, 7][..]),
            (10, "ScheduledMessagesChanged", 2, 100, &[10, 2, 16, 7]),
            (23, "ChatMembersChanged", 2, 100, &[8, 7]),
        ] {
            let key = (field * 8) as u8;
            let mut body = frame(field, &(1..limit).collect::<Vec<_>>());
            body.extend_from_slice(prefix);
            body.extend([key, limit]);
            for wire in bindings(tag, name, &body) {
                assert!(matches!(
                    notification(&wire),
                    Ok(Notification::DialogUpdate(_))
                ));
            }
            body.extend(frame(field, &[limit + 1]));
            reject(tag, name, &body);
        }
        reject(3, "MessagesRemoved", &[18, 0].repeat(101));
    }

    #[test]
    fn empty_hints_reject_even_well_formed_hidden_fields() {
        for (tag, name) in [
            (11, "RecentReactionsChanged"),
            (29, "ContactsChanged"),
            (33, "ContentSettingsChanged"),
            (54, "ConfigurationChanged"),
            (56, "ReconciliationRequired"),
        ] {
            for wire in bindings(tag, name, &[]) {
                assert!(notification(&wire).is_ok());
            }
            reject(tag, name, &[8, 1]);
        }
        for tag in [39, 40, 65] {
            assert!(notification(&any(DIALOG_UPDATE_URL, &frame(tag, &[8, 1]))).is_err());
        }
    }

    #[test]
    fn both_update_bindings_require_one_frame_and_preserve_unknown_cases() {
        let signals = frame(58, &[8, 1, 16, 2]);
        let future = frame(999, &[0xff]);
        for url in [CALL_UPDATE_URL, DIALOG_UPDATE_URL] {
            assert!(notification(&any(url, &[])).is_err());
            assert!(notification(&any(url, &signals)).is_ok());
            for other in [&signals, &frame(59, &[]), &future] {
                let conflict = [signals.as_slice(), other].concat();
                assert!(notification(&any(url, &conflict)).is_err());
            }
            match notification(&any(url, &future)).unwrap() {
                Notification::DialogUpdate(v) | Notification::CallUpdate(v) => {
                    assert!(v.change.is_none());
                }
                _ => panic!("lost versioned binding"),
            }
            assert!(notification(&any(url, &frame(64, &[10, 4, 8, 1, 16, 1]))).is_err());
        }
        let oversized = frame(999, &vec![0; 16 * 1024]);
        assert!(notification(&any(CALL_UPDATE_URL, &oversized)).is_err());
        for wire in bindings(16, "ReadStateChanged", &[40, 0, 16, 1, 10, 2, 8, 7, 120, 1]) {
            assert!(notification(&wire).is_ok());
        }
    }

    #[test]
    fn activity_still_requires_exact_wire_on_both_dialog_paths() {
        let mut typing = vec![10, 2, 8, 7, 16, 1, 24, 1, 34, 2, 8, 1];
        for wire in bindings(52, "TypingChanged", &typing) {
            assert!(matches!(
                notification(&wire),
                Ok(Notification::DialogUpdate(_))
            ));
        }
        typing.extend([120, 1]);
        for wire in bindings(52, "TypingChanged", &typing) {
            assert!(notification(&wire).is_err());
        }
    }

    #[test]
    fn live_selectors_reject_merged_targets_and_removal_fields() {
        let removed = "type.googleapis.com/tinkle.v1.MessagesRemoved";
        let access = "type.googleapis.com/tinkle.v1.ConversationAccessChanged";
        let target = [10, 2, 8, 7];
        let item = [18, 4, 8, 9, 16, 1];
        for bad in [
            vec![10, 4, 8, 7, 16, 8],        // user and room
            vec![10, 4, 8, 7, 8, 8],         // repeated user
            vec![10, 2, 8, 7, 10, 2, 16, 8], // repeated Target
        ] {
            assert!(notification(&any(access, &bad)).is_err());
            let mut envelope = vec![0xda, 1, bad.len() as u8]; // Update.change 27
            envelope.extend(&bad);
            assert!(notification(&any(DIALOG_UPDATE_URL, &envelope)).is_err());
            assert!(notification(&any(removed, &[bad, item.to_vec()].concat())).is_err());
        }
        for bad in [
            vec![8, 9, 8, 10, 16, 1],
            vec![8, 9, 16, 1, 16, 2],
            vec![8, 9, 16, 1, 24, 2, 24, 3],
            vec![8, 9, 16, 129, 128, 128, 128, 16], // scope truncates to 1
        ] {
            let leaf = [&target[..], &[18, bad.len() as u8], &bad].concat();
            assert!(notification(&any(removed, &leaf)).is_err());
            let envelope = [&[26, leaf.len() as u8][..], &leaf].concat();
            assert!(notification(&any(DIALOG_UPDATE_URL, &envelope)).is_err());
        }
        // Legal repeated removals may precede the target and use either field order.
        let valid = [&item[..], &[18, 4, 16, 2, 8, 10], &target].concat();
        assert!(matches!(
            notification(&any(removed, &valid)),
            Ok(Notification::DialogUpdate(_))
        ));
        let frame = [&[26, valid.len() as u8][..], &valid].concat();
        assert!(notification(&any(DIALOG_UPDATE_URL, &frame)).is_ok());
        assert!(notification(&any(DIALOG_UPDATE_URL, &frame.repeat(2))).is_err());
        assert!(notification(&any(removed, &valid).repeat(2)).is_err());
    }
}
