//! Bound repeated envelopes before allocation and reject ambiguous conversation selectors.
use super::{invalid, rpc, Message, TinkleError};
use prost::encoding::{decode_key, decode_varint, skip_field, WireType};

pub(super) const MAX_CURSOR_BYTES: usize = 4096;

fn visit(
    mut wire: &[u8],
    mut field: impl FnMut(u32, &[u8]) -> Result<(), TinkleError>,
) -> Result<(), TinkleError> {
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        if kind == WireType::LengthDelimited {
            let size = decode_varint(&mut wire).map_err(|_| invalid())?;
            let len = usize::try_from(size).map_err(|_| invalid())?;
            let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
            field(tag, body)?;
            wire = rest;
        } else {
            field(tag, &[])?;
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(())
}

fn identity(row: &[u8], target_tag: u32) -> Result<(), TinkleError> {
    let mut seen = 0u32;
    visit(row, |tag, body| {
        // Dialog fields and all Message fields except repeated entities are singular.
        if tag < 32 && !(target_tag == 2 && tag == 7) {
            let bit = 1 << tag;
            if seen & bit != 0 {
                return Err(invalid());
            }
            seen |= bit;
        }
        if tag == target_tag {
            let mut selected = false;
            visit(body, |kind, _| {
                if selected || !matches!(kind, 1 | 2) {
                    return Err(invalid());
                }
                selected = true;
                Ok(())
            })?;
        }
        Ok(())
    })
}

pub(super) fn decode<T: Message + Default>(
    method: &str,
    limit: u32,
    bytes: &[u8],
) -> Result<T, TinkleError> {
    if bytes.len() > 2 * 1024 * 1024 {
        return Err(invalid());
    }
    let mut remaining = match method {
        rpc::GET_DIALOGS => [limit, limit, 200, 100, 1, 0],
        rpc::GET_HISTORY => [limit, 200, 100, 1, 1, 1],
        rpc::GET_MESSAGES => [limit, 200, 100, 0, 0, 0],
        tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES => [limit, 0, 0, 0, 0, 0],
        _ => return Err(invalid()),
    };
    visit(bytes, |tag, body| {
        let slots = remaining.get_mut((tag - 1) as usize).ok_or_else(invalid)?;
        *slots = slots.checked_sub(1).ok_or_else(invalid)?;
        match (method, tag) {
            (rpc::GET_DIALOGS, 1) => identity(body, 1),
            (rpc::GET_DIALOGS, 5) if body.len() > MAX_CURSOR_BYTES => Err(invalid()),
            (rpc::GET_DIALOGS, 2) | (_, 1) => identity(body, 2),
            _ => Ok(()),
        }
    })?;
    T::decode(bytes).map_err(|_| invalid())
}
