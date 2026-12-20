//! Inspect the original fields: decoding merges singular messages and picks the
//! last oneof case. Neither is safe evidence for a removal or withdrawal.
use super::SyncError;
use prost::encoding::{decode_key, decode_varint, skip_field, WireType};

fn invalid() -> SyncError {
    SyncError::Malformed("ambiguous conversation selector".into())
}

#[derive(Clone, Copy)]
pub(super) enum Shape {
    Any,
    Update,
    Target,
    TargetOnly,
    Removals,
    Removal,
    Disclosure,
    Message,
    Marker,
}

/// Follow only the pinned selector fields, leaving repeated entities and
/// unrelated payloads to the typed decoder. Field order is immaterial.
pub(super) fn check(shape: Shape, mut wire: &[u8]) -> Result<(), SyncError> {
    use Shape::*;
    let mut seen = 0u32;
    let mut removals = 0;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(|_| invalid())?;
        let child = match (shape, tag) {
            (Update, _) if kind != WireType::LengthDelimited => return Err(invalid()),
            (Update, 1 | 2 | 7 | 8) => Some(Disclosure),
            (Update, 3) => Some(Removals),
            (Update, 12) => Some(Marker),
            (Update, 15 | 27) => Some(TargetOnly),
            (Update, _) | (Any, 1 | 2) => None,
            (Disclosure, 1) => Some(Message),
            (Message, 2) | (Removals | TargetOnly | Marker, 1) => Some(Target),
            (Message, 1 | 3 | 13 | 14 | 16 | 18 | 19) | (Marker, 2..=4) => None,
            (Removals, 2) => {
                removals += 1;
                if removals > super::MAX_MESSAGE_IDS_PER_REQUEST {
                    return Err(invalid());
                }
                Some(Removal)
            }
            (Target, 1 | 2) | (Removal, 1..=3) => None,
            (Target | Removal | Removals | TargetOnly, _) => return Err(invalid()),
            _ => {
                skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
                continue;
            }
        };
        let bit = match (shape, tag) {
            (Update | Target, _) => 1, // All alternatives share a single slot.
            (Removals, 2) => 0,
            _ => 1u32.checked_shl(tag).ok_or_else(invalid)?,
        };
        if seen & bit != 0 {
            return Err(invalid());
        }
        seen |= bit;
        if let Some(child) = child {
            if kind != WireType::LengthDelimited {
                return Err(invalid());
            }
            let size = decode_varint(&mut wire).map_err(|_| invalid())?;
            let len = usize::try_from(size).map_err(|_| invalid())?;
            let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
            check(child, body)?;
            wire = rest;
        } else if matches!((shape, tag), (Removal, 2)) {
            if kind != WireType::Varint
                || decode_varint(&mut wire).map_err(|_| invalid())? > i32::MAX as u64
            {
                return Err(invalid());
            }
        } else {
            skip_field(kind, tag, &mut wire, Default::default()).map_err(|_| invalid())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::sync::{notification, Notification, DIALOG_UPDATE_URL};
    use prost::Message;
    use prost_types::Any;

    fn any(url: &str, value: &[u8]) -> Vec<u8> {
        Any {
            type_url: url.into(),
            value: value.to_vec(),
        }
        .encode_to_vec()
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
