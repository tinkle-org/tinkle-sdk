//! Private outbox evidence, never accepted from or returned to an RPC.
use super::{p, SendError, Status};
use prost::Message;
use std::collections::BTreeMap;

// Zero cannot start a protobuf. Version, count, then signed key/ID pairs
// in manifest order, followed by the ordinary validated status. Plain status
// rows need no conversion. Scheduled jobs use a different local discriminator.
const ALBUM_V1: &[u8] = b"\0A\x01";

/// Decode only evidence read from the owning intent, not a public response.
pub(crate) fn read(bytes: &[u8]) -> Result<(p::SendStatus, BTreeMap<i64, i64>), SendError> {
    let mut ids = BTreeMap::new();
    let raw = if let Some(rest) = bytes.strip_prefix(ALBUM_V1) {
        let (&count, rest) = rest.split_first().ok_or(SendError::Conflict)?;
        if !(1..=10).contains(&count) {
            return Err(SendError::Conflict);
        }
        let (pairs, raw) = rest
            .split_at_checked(usize::from(count) * 16)
            .ok_or(SendError::Conflict)?;
        for pair in pairs.as_chunks::<16>().0 {
            let (key, id) = pair.split_at(8);
            let key = i64::from_be_bytes(key.try_into().map_err(|_| SendError::Conflict)?);
            let id = i64::from_be_bytes(id.try_into().map_err(|_| SendError::Conflict)?);
            if key == 0
                || id <= 0
                || ids.values().any(|&v| v == id)
                || ids.insert(key, id).is_some()
            {
                return Err(SendError::Conflict);
            }
        }
        raw
    } else {
        bytes
    };
    let status = p::SendStatus::decode(raw).map_err(|_| SendError::Conflict)?;
    // Reject unknown bytes, foreign slots and ambiguous local encodings.
    if encode(status.clone(), &ids)? != bytes {
        return Err(SendError::Conflict);
    }
    Ok((status, ids))
}

/// Only a disclosed sibling can supply the album ID. Until then, store
/// independently accepted IDs separately from all disclosure decisions.
pub(crate) fn encode(
    mut status: p::SendStatus,
    ids: &BTreeMap<i64, i64>,
) -> Result<Vec<u8>, SendError> {
    status.validate().map_err(|_| SendError::Conflict)?;
    let album = status.accepted.iter().find_map(|r| r.album_id);
    let standalone = status.accepted.len() == 1;
    let mut bytes = Vec::new();
    for slot in &mut status.accepted {
        let Some(&id) = ids.get(&slot.idempotency_key) else {
            continue;
        };
        if id <= 0 || slot.message_id.is_some_and(|old| old != id) {
            return Err(SendError::Conflict);
        }
        if standalone || album.is_some() {
            slot.message_id = Some(id);
            slot.album_id = album;
            slot.reference_withheld = Some(false);
        } else {
            if bytes.is_empty() {
                bytes.extend_from_slice(ALBUM_V1);
                bytes.push(0);
            }
            bytes[ALBUM_V1.len()] += 1;
            bytes.extend_from_slice(&slot.idempotency_key.to_be_bytes());
            bytes.extend_from_slice(&id.to_be_bytes());
        }
    }
    status.validate().map_err(|_| SendError::Conflict)?;
    status.encode(&mut bytes).map_err(|_| SendError::Storage)?;
    Ok(bytes)
}

/// Both selector-only recovery and ordinary query/cancel pass through this
/// boundary. The generic reducer sees only the status, never the envelope.
pub(super) fn reduce(
    bytes: &[u8],
    decide: impl FnOnce(&[u8]) -> Result<Option<super::ReducedAction>, SendError>,
) -> Result<Option<super::ReducedAction>, SendError> {
    let (prior, ids) = read(bytes)?;
    let Some((state, response, evidence)) = decide(&prior.encode_to_vec())? else {
        return Ok(None);
    };
    let next = p::SendStatus::decode(evidence.as_slice()).map_err(|_| SendError::Conflict)?;
    if !next.follows(&prior) {
        return Err(SendError::Conflict);
    }
    Ok(Some((state, response, encode(next, &ids)?)))
}
