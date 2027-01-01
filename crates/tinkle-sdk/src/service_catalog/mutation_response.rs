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

/// Sender identities are evidence, not optional hints. A mixed oneof must
/// not turn a malformed acceptance into an apparently withheld success.
pub(crate) fn send_receipt(
    method: &str,
    wire: &[u8],
    entries: &mut Vec<p::Update>,
) -> Result<Vec<u8>, TinkleError> {
    let receipt = action_receipt(method, wire, entries)?;
    for frame in ordinary_updates(method, wire, false)? {
        let mut rest = frame;
        while !rest.is_empty() {
            let Ok((tag, kind)) = decode_key(&mut rest) else {
                break;
            };
            if tag == 5 {
                exact_fields(".tinkle.v1.Update", frame)?;
                tinkle_sdk_schema::sync::validate_update_selectors(frame).map_err(|_| invalid())?;
                break;
            }
            if skip_field(kind, tag, &mut rest, Default::default()).is_err() {
                break;
            }
        }
    }
    Ok(receipt)
}

/// Separate complete siblings before decoding the owning receipt. Never let a
/// malformed change discard a status, or merged singular fields prove success.
#[cfg(tinkle_async_actions)]
pub(crate) fn action_receipt(
    method: &str,
    mut wire: &[u8],
    entries: &mut Vec<p::Update>,
) -> Result<Vec<u8>, TinkleError> {
    if wire.len() > 4 * 1024 * 1024 {
        return Err(invalid());
    }
    let output = tinkle_sdk_schema::methods::RPC_INVENTORY
        .iter()
        .find(|rpc| rpc.path == method)
        .ok_or_else(invalid)?
        .output_type;
    let updates = descriptor(output)?
        .field
        .iter()
        .find(|f| {
            f.name() == "updates" && f.type_name() == ".tinkle.v1.Update" && f.label == Some(3)
        })
        .ok_or_else(invalid)?
        .number() as u32;
    let mut receipt = Vec::new();
    let mut seen = HashSet::new();
    let mut count = 0;
    let mut wrong_envelope = false;
    while !wire.is_empty() {
        let start = wire;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if tag != updates || kind != WireType::LengthDelimited {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
            if tag != updates {
                receipt.extend_from_slice(&start[..start.len() - wire.len()]);
            } else if tinkle_sdk_schema::methods::is_social_edit(method)
                || crate::publications::owns(method)
                || tinkle_sdk_schema::methods::is_billing_operation(method)
                || tinkle_sdk_schema::methods::is_direct_call_command(method)
                || tinkle_sdk_schema::methods::is_call_control(method)
            {
                // A scalar in place of updates is neither an empty success
                // nor an additional receipt ID. Still drain siblings.
                wrong_envelope = true;
            }
            continue;
        }
        count += 1;
        if count > 4096 {
            return Err(invalid());
        }
        let frame = body(&mut wire)?;
        if tinkle_sdk_schema::sync::validate_update_selectors(frame).is_err() {
            continue;
        }
        if exact_fields(".tinkle.v1.Update", frame).is_err() {
            continue;
        }
        if let Ok(entry) = p::Update::decode(frame) {
            if entry.change.is_some() && seen.insert(entry.encode_to_vec()) {
                entries.push(entry);
            }
        }
    }
    if wrong_envelope {
        return Err(invalid());
    }
    if method == ch::DELETE_PARTICIPANT_HISTORY {
        // Affected is itself a DeleteHistoryResponse with updates at field 6.
        // Never merge two affected envelopes or decode their siblings as proof.
        let mut rest = receipt.as_slice();
        if decode_key(&mut rest).map_err(|_| invalid())? != (1, WireType::LengthDelimited) {
            return Err(invalid());
        }
        let nested = body(&mut rest)?;
        if !rest.is_empty() {
            return Err(invalid());
        }
        let mut inner = Vec::new();
        let result = action_receipt(m::DELETE_HISTORY, nested, &mut inner);
        for entry in inner {
            // Presence is determined on the wire, even if every outer sibling
            // was unknown. Only independent withdrawals survive precedence.
            if count != 0 && !nested_withdrawal(&entry) {
                continue;
            }
            if seen.insert(entry.encode_to_vec()) {
                if entries.len() >= 4096 {
                    return Err(invalid());
                }
                entries.push(entry);
            }
        }
        let affected = p::DeleteHistoryResponse::decode(&*result?).map_err(|_| invalid())?;
        return Ok(p::DeleteParticipantHistoryResponse {
            affected: Some(affected),
            updates: vec![],
        }
        .encode_to_vec());
    }
    exact_fields(output, &receipt)?;
    Ok(receipt)
}

#[cfg(tinkle_async_actions)]
fn nested_withdrawal(entry: &p::Update) -> bool {
    use p::update::Change::*;
    matches!(
        entry.change,
        Some(
            MessagesRemoved(_)
                | ConversationAccessChanged(_)
                | DialogRemoved(_)
                | ChatRemoved(_)
                | ChatMembersChanged(_)
                | ChatMemberPermissionsChanged(_)
                | UserChanged(_)
                | ContactsChanged(_)
                | PeerBlockChanged(_)
                | PrivacyChanged(_)
                | NotificationSettingsChanged(_)
                | ContentSettingsChanged(_)
                | ProfilePhotosChanged(_)
                | SessionChanged(_)
        )
    )
}

/// Status reads have no update list. Validate the one original snapshot without
/// imposing the smaller receipt budget on independently disclosed bodies.
#[cfg(tinkle_async_actions)]
pub(crate) fn check_status(method: &str, mut wire: &[u8]) -> Result<(), TinkleError> {
    if method == m::GET_CHAT_PHOTO_UPDATE {
        exact_fields(".tinkle.v1.GetChatPhotoUpdateResponse", wire)?;
    }
    let output = tinkle_sdk_schema::methods::RPC_INVENTORY
        .iter()
        .find(|rpc| rpc.path == method)
        .ok_or_else(invalid)?
        .output_type;
    let mut found = false;
    while !wire.is_empty() {
        let start = wire;
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        if tag == 1 {
            if found {
                return Err(invalid());
            }
            exact_fields(output, &start[..start.len() - wire.len()])?;
            found = true;
        }
    }
    found.then_some(()).ok_or_else(invalid)
}

// Ordinary replies can carry the same Update on many routes. Use the pinned output
// type, not an assumed tag (DeleteMessages: 2, EditMessage: 4, DeleteHistory: 6).
pub(crate) fn ordinary_updates<'a>(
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
    // These routes check the disclosed message only. EditMessage uses full
    // receipt validation below, including the sidecars.
    let check_message =
        validate_receipt && matches!(method, m::SEND_REACTION | m::SEND_VOTE | m::CLOSE_POLL);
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
            tinkle_sdk_schema::sync::validate_update_selectors(frame).ok()?;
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
    use tinkle_sdk_schema::methods::{
        analyticsservice as reports, callsservice as calls, filesservice as files,
    };
    match method {
        calls::SET_CALL_RATING | calls::SUBMIT_CALL_DIAGNOSTICS if !bytes.is_empty() => {
            return Err(invalid())
        }
        reports::GET_ANALYTICS_ACCESS
        | reports::GET_ANALYTICS_SERIES
        | reports::GET_GROUP_STATS
        | reports::GET_CHANNEL_STATS
        | reports::GET_MESSAGE_STATS
        | reports::GET_POLL_STATS
        | reports::GET_DAILY_STATS
        | reports::GET_POST_STATS
        | files::BEGIN_UPLOAD
        | files::UPLOAD_PART
        | files::GET_UPLOAD_STATUS
        | files::COMPLETE_UPLOAD
        | files::ABORT_UPLOAD
        | files::GET_FILE_INFO
        | files::DOWNLOAD_PART
        | calls::GET_GROUP_CALL
        | calls::GET_GROUP_CALL_CONNECTION
        | calls::NEGOTIATE_GROUP_CALL_CONNECTION
        | calls::GET_GROUP_CALL_PARTICIPANTS
        | calls::LIST_GROUP_CALL_PARTICIPANTS
        | calls::LIST_GROUP_CALL_INVITATIONS
        | calls::LIST_GROUP_CALLS => {
            let rpc = tinkle_sdk_schema::methods::RPC_INVENTORY
                .iter()
                .find(|r| r.path == method)
                .ok_or_else(invalid)?;
            return exact_fields(rpc.output_type, bytes);
        }
        calls::GET_CALL => return exact_fields(".tinkle.v1.GetCallResponse", bytes),
        calls::GET_CALL_CONNECTION => {
            return exact_fields(".tinkle.v1.GetCallConnectionResponse", bytes)
        }
        calls::LIST_ACTIVE_CALLS => {
            return exact_fields(".tinkle.v1.ListActiveCallsResponse", bytes)
        }
        _ => {}
    }
    // Check the original selectors before prost can merge singular fields. Other
    // domains and future single change cases retain their existing hint semantics.
    for frame in ordinary_updates(method, bytes, true)? {
        if frame.is_empty() {
            continue;
        }
        tinkle_sdk_schema::sync::validate_update_selectors(frame).map_err(|_| invalid())?;
        let mut wire = frame;
        let (tag, _) = decode_key(&mut wire).map_err(|_| invalid())?;
        if matches!(tag, 1..=3 | 7 | 8 | 12 | 15 | 27) {
            exact(".tinkle.v1.Update", frame, 0, false)?;
        }
    }
    let updates = match method {
        ch::READ_CHANNEL_HISTORY | ch::DELETE_CHANNEL_HISTORY | ch::DELETE_CHANNEL_MESSAGES => 2,
        m::MARK_HISTORY_READ | m::READ_THREAD | m::READ_MENTIONS | m::READ_REACTIONS => 2,
        m::SET_DRAFT | m::SET_DIALOG_PIN | m::MOVE_DIALOG_TO_SPACE => 1,
        m::DELETE_MESSAGES | m::SET_MESSAGE_PIN | m::UNPIN_ALL_MESSAGES => 2,
        m::EDIT_MESSAGE => 4,
        m::DELETE_HISTORY => 6,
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

/// Check the original envelope, including updates that would be filtered
/// during extraction and explicitly encoded scalar defaults.
#[cfg(tinkle_boost_rejection)]
pub(crate) fn sole_message(mut wire: &[u8], tag: u32) -> bool {
    matches!(decode_key(&mut wire), Ok((n, WireType::LengthDelimited)) if n == tag)
        && body(&mut wire).is_ok()
        && wire.is_empty()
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
    if name == ".google.protobuf.Empty" {
        return wire.is_empty().then_some(()).ok_or_else(invalid);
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
                } else if matches!(field.r#type, Some(8 | 14))
                    || (matches!(field.r#type, Some(5 | 13 | 17)) && field.label == Some(3))
                {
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
    // Width applies to hints too. int32 and enums sign extend; uint32 and
    // zigzag sint32 use 32 unsigned bits. Never narrow uint64 progress.
    if matches!(field.r#type, Some(5 | 14)) && value != value as i32 as i64 as u64 {
        return Err(invalid());
    }
    if matches!(field.r#type, Some(13 | 17)) && value > u64::from(u32::MAX) {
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
            .or_else(|| {
                let (parent, local) = name.rsplit_once('.')?;
                descriptor(parent)
                    .ok()?
                    .enum_type
                    .iter()
                    .find(|e| e.name() == local)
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
