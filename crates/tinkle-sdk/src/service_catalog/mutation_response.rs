//! Exact receipt fields before protobuf decoding can merge contradictory evidence.
use crate::TinkleError;
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use prost_types::{DescriptorProto, FileDescriptorSet};
use std::{collections::HashSet, sync::OnceLock};
use tinkle_sdk_schema::{
    methods::{
        accountservice as a, channelsservice as ch, contactsservice as c, messagesservice as m,
    },
    proto as p,
};

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid mutation response fields".into())
}

// Ordinary replies can carry the same Update on many routes. Use the pinned output
// type, not an assumed tag (DeleteMessages: 2, EditMessage: 4, DeleteHistory: 6).
fn ordinary_updates<'a>(
    method: &str,
    mut wire: &'a [u8],
    validate_receipt: bool,
) -> Result<Vec<&'a [u8]>, TinkleError> {
    let mut frames = Vec::new();
    let Some(rpc) = tinkle_sdk_schema::methods::RPC_INVENTORY
        .iter()
        .find(|rpc| rpc.path == method)
    else {
        return Ok(frames);
    };
    let output = descriptor(rpc.output_type)?;
    let Some(updates) = output.field.iter().find(|f| {
        f.name() == "updates" && f.type_name() == ".tinkle.v1.Update" && f.label == Some(3)
    }) else {
        return Ok(frames);
    };
    // These receipts can write a message independently of the updates list.
    let check_message = validate_receipt
        && matches!(
            method,
            m::EDIT_MESSAGE | m::SEND_REACTION | m::SEND_VOTE | m::CLOSE_POLL
        );
    let mut seen_message = false;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag == updates.number() as u32 && kind == WireType::LengthDelimited {
            if frames.len() >= 4096 {
                return Err(invalid());
            }
            frames.push(body(&mut wire)?);
        } else if check_message && tag == 1 {
            if seen_message || kind != WireType::LengthDelimited {
                return Err(invalid());
            }
            seen_message = true;
            exact(".tinkle.v1.Message", body(&mut wire)?, 0, false)?;
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(frames)
}

/// On a bad receipt, inspect only complete Update frames. In particular, never
/// let prost merge duplicate affected envelopes or oneof selectors into evidence.
pub(crate) fn channel_negatives(method: &str, bytes: &[u8]) -> Vec<p::Update> {
    let frames = if !matches!(
        method,
        ch::READ_CHANNEL_HISTORY | ch::DELETE_CHANNEL_HISTORY | ch::DELETE_CHANNEL_MESSAGES
    ) {
        // A bad receipt body must not veto independently framed withdrawals.
        ordinary_updates(method, bytes, false).unwrap_or_default()
    } else {
        if bytes.len() > 1024 * 1024 {
            return Vec::new();
        }
        let mut frames = Vec::new();
        let Ok(affected) = split_updates(bytes, &mut frames) else {
            return Vec::new();
        };
        if let (ch::DELETE_CHANNEL_MESSAGES, Some(nested)) = (method, affected) {
            let outer = frames.len();
            if split_updates(nested, &mut frames).is_err() {
                frames.truncate(outer);
            }
        }
        frames
    };
    frames
        .into_iter()
        .filter_map(|frame| {
            // The descriptor walk rejects unknown, repeated singular and conflicting
            // oneof fields. Decode the same frame independently for wire types.
            exact(".tinkle.v1.Update", frame, 0, false).ok()?;
            let update = p::Update::decode(frame).ok()?;
            use p::update::Change::*;
            let valid = match update.change.as_ref()? {
                MessagesRemoved(v) => crate::services::validate_target(v.target.as_ref()).is_ok(),
                ConversationAccessChanged(v) => {
                    crate::services::validate_target(v.target.as_ref()).is_ok()
                }
                ChatRemoved(v) => v.chat_id > 0,
                ChatMembersChanged(v) => {
                    v.chat_id > 0
                        && v.user_ids.len() <= 100
                        && v.user_ids.iter().all(|id| *id > 0)
                        && v.user_ids.iter().collect::<HashSet<_>>().len() == v.user_ids.len()
                }
                ChatMemberPermissionsChanged(v) => v.chat_id > 0 && v.user_id > 0,
                DialogRemoved(v) => crate::services::validate_target(v.target.as_ref()).is_ok(),
                PeerBlockChanged(v) => v.user_id > 0,
                PrivacyChanged(v) => v.kind() != p::PrivacyKind::Unspecified,
                ReconciliationRequired(_) => true,
                _ => false,
            };
            valid.then_some(update)
        })
        .collect()
}

fn split_updates<'a>(
    mut wire: &'a [u8],
    frames: &mut Vec<&'a [u8]>,
) -> Result<Option<&'a [u8]>, TinkleError> {
    let mut affected = None;
    let mut singular = 0;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag == 1 {
            singular += 1;
        }
        match (tag, kind) {
            (1, WireType::LengthDelimited) => affected = Some(body(&mut wire)?),
            (2, WireType::LengthDelimited) => {
                if frames.len() >= 4096 {
                    return Err(invalid());
                }
                frames.push(body(&mut wire)?);
            }
            _ => skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?,
        }
    }
    Ok(affected.filter(|_| singular == 1))
}

/// Check conversation evidence on ordinary replies. Only the explicit routes
/// below additionally opt in to full receipt validation.
pub(crate) fn validate(method: &str, bytes: &[u8]) -> Result<(), TinkleError> {
    // Check the original selectors before prost can merge singular fields. Other
    // domains and future single change cases retain their existing hint semantics.
    for frame in ordinary_updates(method, bytes, true)? {
        if frame.is_empty() {
            continue;
        }
        let mut wire = frame;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        if !wire.is_empty() {
            return Err(invalid());
        }
        if matches!(tag, 1..=3 | 7 | 8 | 12 | 15 | 27) {
            exact(".tinkle.v1.Update", frame, 0, false)?;
        }
    }
    let updates = match method {
        ch::READ_CHANNEL_HISTORY | ch::DELETE_CHANNEL_HISTORY | ch::DELETE_CHANNEL_MESSAGES => 2,
        a::UPDATE_NOTIFICATION_SETTING
        | a::RESET_NOTIFICATION_SETTINGS
        | a::SET_PRIVACY
        | a::CHANGE_PHONE_NUMBER
        | a::SET_CONTENT_SETTING
        | a::UPDATE_PROFILE
        | a::UPDATE_USERNAME
        | a::CONFIRM_SESSION
        | a::REVOKE_SESSION
        | a::REVOKE_SESSIONS
        | c::ADD_CONTACT
        | c::DELETE_BY_PHONES
        | c::RESET_SAVED
        | c::BLOCK
        | c::UNBLOCK => 2,
        a::SELECT_PROFILE_PHOTO | c::IMPORT_CONTACTS => 3,
        a::DELETE_PROFILE_PHOTO | c::DELETE_CONTACTS => 4,
        _ => return Ok(()),
    };
    if bytes.len() > 1024 * 1024 {
        return Err(invalid());
    }
    let name = format!(
        ".tinkle.v1.{}Response",
        method.rsplit('/').next().ok_or_else(invalid)?
    );
    let mut wire = bytes;
    let mut receipt = Vec::new();
    let mut update_fields = Vec::new();
    let mut known_updates = Vec::new();
    let mut count = 0;
    while !wire.is_empty() {
        let start = wire;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag == updates {
            if kind != WireType::LengthDelimited || count == 4096 {
                return Err(invalid());
            }
            count += 1;
            let framed = wire;
            let update = body(&mut wire)?;
            let mut fields = update;
            if !fields.is_empty() {
                let (tag, kind) = decode_key(&mut fields).map_err(|_| invalid())?;
                if kind != WireType::LengthDelimited {
                    return Err(invalid());
                }
                body(&mut fields)?;
                if !fields.is_empty() {
                    return Err(invalid());
                }
                // Future change cases remain opaque hints, never receipt evidence.
                if descriptor(".tinkle.v1.Update")?
                    .field
                    .iter()
                    .any(|f| f.number == Some(tag as i32))
                {
                    // Batch descriptor validation instead of rebuilding its registry per hint.
                    let framed = &framed[..framed.len() - wire.len()];
                    if update_fields.len() + framed.len() + 1 > 262144 {
                        update_layout(&update_fields)?;
                        update_fields.clear();
                    }
                    // ConfirmSessionResponse has repeated Update at field 2 and no required receipt.
                    update_fields.push(0x12);
                    update_fields.extend_from_slice(framed);
                    known_updates.push(update);
                }
            }
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
            receipt.extend_from_slice(&start[..start.len() - wire.len()]);
        }
    }
    update_layout(&update_fields)?;
    for update in known_updates {
        exact(".tinkle.v1.Update", update, 0, false)?;
    }
    exact_fields(&name, &receipt)
}

fn update_layout(fields: &[u8]) -> Result<(), TinkleError> {
    if fields.is_empty() {
        return Ok(());
    }
    tinkle_sdk_schema::wire::validate_message(".tinkle.v1.ConfirmSessionResponse", fields)
        .map_err(|_| invalid())
}

fn body<'a>(wire: &mut &'a [u8]) -> Result<&'a [u8], TinkleError> {
    let size =
        usize::try_from(decode_varint(wire).map_err(|_| invalid())?).map_err(|_| invalid())?;
    let (value, rest) = wire.split_at_checked(size).ok_or_else(invalid)?;
    *wire = rest;
    Ok(value)
}

fn descriptors() -> Result<&'static FileDescriptorSet, TinkleError> {
    static DESCRIPTORS: OnceLock<Result<FileDescriptorSet, prost::DecodeError>> = OnceLock::new();
    DESCRIPTORS
        .get_or_init(|| FileDescriptorSet::decode(p::FILE_DESCRIPTOR_SET))
        .as_ref()
        .map_err(|_| invalid())
}

fn descriptor(name: &str) -> Result<&'static DescriptorProto, TinkleError> {
    // Top-level RPC outputs and Update fields are on every ordinary reply path.
    // Avoid formatting a qualified path for each unrelated descriptor per field.
    if let Some(short) = name
        .strip_prefix(".tinkle.v1.")
        .filter(|s| !s.contains('.'))
    {
        return descriptors()?
            .file
            .iter()
            .filter(|file| file.package() == "tinkle.v1")
            .flat_map(|file| &file.message_type)
            .find(|message| message.name() == short)
            .ok_or_else(invalid);
    }
    fn find<'a>(
        prefix: &str,
        messages: &'a [DescriptorProto],
        name: &str,
    ) -> Option<&'a DescriptorProto> {
        for message in messages {
            let path = format!("{prefix}.{}", message.name.as_deref()?);
            if path == name {
                return Some(message);
            }
            if let Some(found) = find(&path, &message.nested_type, name) {
                return Some(found);
            }
        }
        None
    }
    descriptors()?
        .file
        .iter()
        .find_map(|f| {
            find(
                &format!(".{}", f.package.as_deref().unwrap_or_default()),
                &f.message_type,
                name,
            )
        })
        .ok_or_else(invalid)
}

// Reuse the schema's recursive field-number/type validator; add multiplicity and
// scalar checks here without changing the request or generated schema contract.
pub(crate) fn exact_fields(name: &str, bytes: &[u8]) -> Result<(), TinkleError> {
    tinkle_sdk_schema::wire::validate_message(name, bytes).map_err(|_| invalid())?;
    exact(name, bytes, 0, true)
}

fn exact(name: &str, mut wire: &[u8], depth: usize, receipt: bool) -> Result<(), TinkleError> {
    if depth > 32 {
        return Err(invalid());
    }
    // Imported Timestamp descriptors may be absent from the pinned descriptor set.
    if name == ".google.protobuf.Timestamp" {
        let mut seen = HashSet::new();
        while !wire.is_empty() {
            let (tag, WireType::Varint) = decode_key(&mut wire).map_err(|_| invalid())? else {
                return Err(invalid());
            };
            if !seen.insert(tag) {
                return Err(invalid());
            }
            let value = decode_varint(&mut wire).map_err(|_| invalid())?;
            if tag == 2 && value >= 1_000_000_000 {
                return Err(invalid());
            }
        }
        return Ok(());
    }
    let message = descriptor(name)?;
    let mut fields = HashSet::new();
    let mut oneofs = HashSet::new();
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        let field = message
            .field
            .iter()
            .find(|f| f.number == Some(tag as i32))
            .ok_or_else(invalid)?;
        if (field.label != Some(3) && !fields.insert(tag))
            || field.oneof_index.is_some_and(|i| !oneofs.insert(i))
        {
            return Err(invalid());
        }
        match kind {
            WireType::Varint => scalar(
                field,
                decode_varint(&mut wire).map_err(|_| invalid())?,
                receipt,
            )?,
            WireType::LengthDelimited => {
                let mut value = body(&mut wire)?;
                if field.r#type == Some(11) {
                    exact(
                        field.type_name.as_deref().ok_or_else(invalid)?,
                        value,
                        depth + 1,
                        receipt,
                    )?;
                } else if matches!(field.r#type, Some(8 | 14)) {
                    while !value.is_empty() {
                        scalar(
                            field,
                            decode_varint(&mut value).map_err(|_| invalid())?,
                            receipt,
                        )?;
                    }
                }
            }
            _ => skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?,
        }
    }
    Ok(())
}

fn scalar(
    field: &prost_types::FieldDescriptorProto,
    value: u64,
    receipt: bool,
) -> Result<(), TinkleError> {
    if field.r#type == Some(8) && value > 1 {
        return Err(invalid());
    }
    // A future enum is opaque; a wide integer must not truncate into a known value.
    if (field.r#type == Some(14) || field.name.as_deref() == Some("deleted_count"))
        && value != value as i32 as i64 as u64
    {
        return Err(invalid());
    }
    // Unusable hint enums request conservative repair in their domain owner.
    if receipt && field.r#type == Some(14) {
        let name = field.type_name.as_deref().ok_or_else(invalid)?;
        let enumeration = descriptors()?
            .file
            .iter()
            .find_map(|f| {
                f.enum_type.iter().find(|e| {
                    format!(
                        ".{}.{}",
                        f.package.as_deref().unwrap_or_default(),
                        e.name.as_deref().unwrap_or_default()
                    ) == name
                })
            })
            .ok_or_else(invalid)?;
        if !enumeration
            .value
            .iter()
            .any(|v| v.number.is_some_and(|n| n as i64 as u64 == value))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "mutation_response_tests.rs"]
mod tests;
