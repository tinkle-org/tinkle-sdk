//! Bounded descriptor-driven unknown-field rejection without reserializing original request bytes.
use crate::{proto, sync::SyncError};
use prost::{encoding::WireType, Message};
use prost_types::{
    field_descriptor_proto::Type, DescriptorProto, FieldDescriptorProto, FileDescriptorSet,
};
use std::{collections::HashMap, sync::OnceLock};

pub(crate) const MAX_MESSAGE_BYTES: usize = 256 * 1024;
pub(crate) const MAX_DEPTH: usize = 32;
pub(crate) const MAX_FIELDS: usize = 65_536;

fn descriptors() -> Result<&'static FileDescriptorSet, SyncError> {
    static DESCRIPTORS: OnceLock<Result<FileDescriptorSet, prost::DecodeError>> = OnceLock::new();
    DESCRIPTORS
        .get_or_init(|| FileDescriptorSet::decode(proto::FILE_DESCRIPTOR_SET))
        .as_ref()
        .map_err(|_| invalid())
}

/// Validate recursive known field numbers/types while preserving byte-order and explicit presence.
pub fn validate_request(method: &str, bytes: &[u8]) -> Result<(), SyncError> {
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(invalid());
    }
    let descriptors = descriptors()?;
    let method = method.strip_prefix('/').ok_or_else(invalid)?;
    let (service, name) = method.split_once('/').ok_or_else(invalid)?;
    let input = descriptors
        .file
        .iter()
        .find_map(|f| {
            f.service.iter().find_map(|s| {
                if format!(
                    "{}.{}",
                    f.package.as_deref().unwrap_or_default(),
                    s.name.as_deref().unwrap_or_default()
                ) != service
                {
                    return None;
                }
                s.method
                    .iter()
                    .find(|m| m.name.as_deref() == Some(name))
                    .and_then(|m| m.input_type.clone())
            })
        })
        .ok_or_else(invalid)?;
    validate_message(&input, bytes)
}

/// Reject unknown/reserved fields in an exact schema type before any source assembly.
pub fn validate_message(name: &str, bytes: &[u8]) -> Result<(), SyncError> {
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(invalid());
    }
    let mut fields = 0usize;
    validate(name, bytes, 0, &mut fields)
}

/// Reserve every possible UUID in an older channel photo intent, even if its
/// singular fields were repeated. This negative-only scan never admits a request.
pub fn channel_photo_keys(bytes: &[u8]) -> Result<Vec<&str>, SyncError> {
    validate_message(".tinkle.v1.EditPhotoRequest", bytes)?;
    request_keys(bytes, 3)
}

/// Actor-owned profile keys remain reserved when a completed row is retired.
pub fn profile_photo_keys(bytes: &[u8]) -> Result<Vec<&str>, SyncError> {
    validate_message(".tinkle.v1.SetProfilePhotoRequest", bytes)?;
    request_keys(bytes, 3)
}

/// A sticker create and update share one actor UUID namespace. Parse the
/// original method, never infer which field carries the key from its value.
pub fn asset_change_key(method: &str, bytes: &[u8]) -> Result<String, SyncError> {
    crate::sync::validate_action_selector(method, bytes)?;
    match retained_asset_keys(method, bytes)?.as_slice() {
        [id] => Ok((*id).to_owned()),
        _ => Err(invalid()),
    }
}

/// Negative-only migration input. Repeated fields reserve all possible keys,
/// but never authorize the corresponding legacy request for submission.
pub fn retained_asset_keys<'a>(method: &str, bytes: &'a [u8]) -> Result<Vec<&'a str>, SyncError> {
    use crate::methods::stickersservice as s;
    validate_request(method, bytes)?;
    let field = match method {
        s::CREATE_STICKER_ASSET => 4,
        s::UPDATE_STICKER_ASSET => 5,
        _ => return Err(invalid()),
    };
    request_keys(bytes, field)
}

fn request_keys(mut bytes: &[u8], field: u32) -> Result<Vec<&str>, SyncError> {
    use prost::encoding::{decode_key, skip_field};
    let mut keys = Vec::new();
    while !bytes.is_empty() {
        let (tag, kind) = decode_key(&mut bytes).map_err(|_| invalid())?;
        if tag == field {
            let len = usize::try_from(varint(&mut bytes)?).map_err(|_| invalid())?;
            let (key, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
            let key = std::str::from_utf8(key).map_err(|_| invalid())?;
            if crate::sync::session_id(key) {
                keys.push(key);
            }
            bytes = rest;
        } else {
            skip_field(kind, tag, &mut bytes, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(keys)
}

/// Share the pinned registry across requests and updates, never the traversal budget.
pub(crate) fn descriptor(name: &str) -> Result<&'static DescriptorProto, SyncError> {
    static TYPES: OnceLock<HashMap<String, &'static DescriptorProto>> = OnceLock::new();
    let descriptors = descriptors()?;
    TYPES
        .get_or_init(|| message_types(descriptors))
        .get(name)
        .copied()
        .ok_or_else(invalid)
}

fn message_types(descriptors: &FileDescriptorSet) -> HashMap<String, &DescriptorProto> {
    let mut types = HashMap::new();
    for file in &descriptors.file {
        for message in &file.message_type {
            register(
                &mut types,
                file.package.as_deref().unwrap_or_default(),
                message,
            );
        }
    }
    // The registry descriptor can omit imported well-known types. Keep Timestamp
    // validation strict even when its descriptor is not embedded (e.g. PollSource.close_date).
    static TIMESTAMP: OnceLock<DescriptorProto> = OnceLock::new();
    let timestamp = TIMESTAMP.get_or_init(|| DescriptorProto {
        field: [(1, Type::Int64), (2, Type::Int32)]
            .into_iter()
            .map(|(number, ty)| FieldDescriptorProto {
                number: Some(number),
                r#type: Some(ty as i32),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    types
        .entry(".google.protobuf.Timestamp".into())
        .or_insert(timestamp);
    // A release is an explicit, empty oneof arm, never a missing selection.
    static EMPTY: OnceLock<DescriptorProto> = OnceLock::new();
    types
        .entry(".google.protobuf.Empty".into())
        .or_insert_with(|| EMPTY.get_or_init(Default::default));
    types
}

/// Include nested messages so unknown fields cannot hide inside a source, preview or CAS record.
fn register<'a>(
    types: &mut HashMap<String, &'a DescriptorProto>,
    prefix: &str,
    message: &'a DescriptorProto,
) {
    let name = format!("{}.{}", prefix, message.name.as_deref().unwrap_or_default());
    types.insert(format!(".{name}"), message);
    for nested in &message.nested_type {
        register(types, &name, nested);
    }
}

/// Wire type of one unpacked proto3 value.
pub(crate) fn wire_type(ty: Type) -> WireType {
    match ty {
        Type::Double | Type::Fixed64 | Type::Sfixed64 => WireType::SixtyFourBit,
        Type::Float | Type::Fixed32 | Type::Sfixed32 => WireType::ThirtyTwoBit,
        Type::String | Type::Message | Type::Bytes => WireType::LengthDelimited,
        _ => WireType::Varint,
    }
}

/// Traverse bounded wire fields, allowing protobuf's legal packed/unpacked numeric encodings.
fn validate(
    name: &str,
    mut bytes: &[u8],
    depth: usize,
    fields: &mut usize,
) -> Result<(), SyncError> {
    if depth > MAX_DEPTH {
        return Err(invalid());
    }
    let message = descriptor(name)?;
    while !bytes.is_empty() {
        *fields += 1;
        if *fields > MAX_FIELDS {
            return Err(invalid());
        }
        let key = varint(&mut bytes)?;
        let number = i32::try_from(key >> 3).map_err(|_| invalid())?;
        let wire = key & 7;
        let field = message
            .field
            .iter()
            .find(|f| f.number == Some(number))
            .ok_or_else(invalid)?;
        let ty = Type::try_from(field.r#type.ok_or_else(invalid)?).map_err(|_| invalid())?;
        let expected = wire_type(ty) as u64;
        let packed = wire == 2 && field.label == Some(3) && expected != 2;
        if wire != expected && !packed {
            return Err(invalid());
        }
        match wire {
            0 => {
                varint(&mut bytes)?;
            }
            1 | 5 => {
                let n = if wire == 1 { 8 } else { 4 };
                bytes = bytes.get(n..).ok_or_else(invalid)?;
            }
            2 => {
                let n = usize::try_from(varint(&mut bytes)?).map_err(|_| invalid())?;
                let body = bytes.get(..n).ok_or_else(invalid)?;
                bytes = bytes.get(n..).ok_or_else(invalid)?;
                if ty == Type::Message {
                    validate(
                        field.type_name.as_deref().ok_or_else(invalid)?,
                        body,
                        depth + 1,
                        fields,
                    )?;
                }
                if packed {
                    let mut packed = body;
                    while !packed.is_empty() {
                        match expected {
                            0 => {
                                varint(&mut packed)?;
                            }
                            1 => packed = packed.get(8..).ok_or_else(invalid)?,
                            5 => packed = packed.get(4..).ok_or_else(invalid)?,
                            _ => return Err(invalid()),
                        }
                    }
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

/// Checked ten-byte unsigned wire integer; groups and overflowing tags cannot bypass validation.
fn varint(bytes: &mut &[u8]) -> Result<u64, SyncError> {
    let mut n = 0u64;
    for i in 0..10 {
        let b = *bytes.first().ok_or_else(invalid)?;
        *bytes = &bytes[1..];
        if i == 9 && b > 1 {
            return Err(invalid());
        }
        n |= u64::from(b & 127) << (i * 7);
        if b & 128 == 0 {
            return Ok(n);
        }
    }
    Err(invalid())
}
fn invalid() -> SyncError {
    SyncError::InvalidUpdate("invalid or unknown request field".into())
}
