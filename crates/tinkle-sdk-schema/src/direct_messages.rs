//! Application payloads for negotiated incoming text DM recovery.
//! Authorization and checkpoint continuity remain the binding's responsibility.

use crate::{proto, sync::validate_update_selectors, wire};
use prost::encoding::{decode_key, decode_varint, WireType};
use prost::Message as _;
use proto::DirectMessageRecoveryBaselineReason as Reason;

/// Rejection without message contents, identifiers or decoder diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RecoveryError {
    #[error("invalid direct message recovery baseline")]
    InvalidBaseline,
    #[error("invalid direct message recovery entry")]
    InvalidEntry,
}

/// Require exactly one known reason, checking width before enum conversion.
pub fn baseline(mut raw: &[u8]) -> Result<Reason, RecoveryError> {
    use RecoveryError::InvalidBaseline;
    if decode_key(&mut raw).ok() != Some((1, WireType::Varint)) {
        return Err(InvalidBaseline);
    }
    let value = decode_varint(&mut raw).map_err(|_| InvalidBaseline)?;
    let reason = i32::try_from(value).map_err(|_| InvalidBaseline)?;
    match Reason::try_from(reason) {
        Ok(reason @ (Reason::Initial | Reason::Gap)) if raw.is_empty() => Ok(reason),
        _ => Err(InvalidBaseline),
    }
}

/// Decode one original entry. Only an explicit empty advance returns `Ok(None)`.
pub fn entry(mut raw: &[u8], recipient: i64) -> Result<Option<proto::Message>, RecoveryError> {
    use RecoveryError::InvalidEntry;
    if recipient <= 0 || raw.len() > wire::MAX_MESSAGE_BYTES {
        return Err(InvalidEntry);
    }
    // The sole arm must consume the entire envelope, before any oneof merge.
    let (tag, WireType::LengthDelimited) = decode_key(&mut raw).map_err(|_| InvalidEntry)? else {
        return Err(InvalidEntry);
    };
    let len = decode_varint(&mut raw).map_err(|_| InvalidEntry)?;
    if len != raw.len() as u64 {
        return Err(InvalidEntry);
    }
    match tag {
        2 if raw.is_empty() => return Ok(None),
        1 => (),
        _ => return Err(InvalidEntry),
    }

    // Unlike ordinary notifications, recovery cannot skip unknown fields.
    wire::validate_message(".tinkle.v1.Update", raw).map_err(|_| InvalidEntry)?;
    validate_update_selectors(raw).map_err(|_| InvalidEntry)?;
    let update = proto::Update::decode(raw).map_err(|_| InvalidEntry)?;
    let Some(proto::update::Change::MessageAdded(added)) = update.change else {
        return Err(InvalidEntry);
    };
    let message = added.message.ok_or(InvalidEntry)?;
    if !incoming(&message, recipient) {
        return Err(InvalidEntry);
    }
    Ok(Some(message))
}

/// Check a committed recipient-relative text body, including its current edits.
/// Use [`entry`] on wire data; decoded messages cannot prove selector uniqueness.
pub fn incoming(message: &proto::Message, recipient: i64) -> bool {
    use proto::MessageScheduledState::{NotScheduled, Sent, Unspecified};
    let valid_time = |t: &prost_types::Timestamp| {
        (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
            && (0..1_000_000_000).contains(&t.nanos)
    };
    recipient > 0
        && message.message_id > 0
        && message.from_id > 0
        && message.from_id != recipient
        && message.target.and_then(|t| t.kind) == Some(proto::target::Kind::UserId(message.from_id))
        && matches!(message.accept_seq, Some(1..))
        && message.ttl_period == 0
        && message.body_revision.is_none_or(|revision| revision > 0)
        && message.date.as_ref().is_none_or(valid_time)
        && message.edit_date.as_ref().is_none_or(valid_time)
        && message.reply_to.as_ref().is_none_or(|reply| {
            if let Some(daily) = reply.daily_id {
                daily > 0
                    && reply.reply_to_message_id == 0
                    && reply.reply_to_peer_id == 0
                    && reply.thread_root_id == 0
                    && reply.quote_text.is_empty()
                    && reply.quote_entities.is_empty()
                    && message.schedule_date.is_none()
            } else {
                reply.reply_to_message_id >= 0
                    && reply.reply_to_peer_id >= 0
                    && reply.thread_root_id >= 0
                    && reply.thread_root_id != message.message_id
            }
        })
        && matches!(
            (
                proto::MessageScheduledState::try_from(message.scheduled_state),
                message.schedule_date
            ),
            (Ok(Unspecified | NotScheduled), None) | (Ok(Sent), Some(1..))
        )
        && message.media.is_none()
        && message.album_id.is_none()
        && message.call_summary.is_none()
        && !message.message.trim().is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{target::Kind, Message, MessageScheduledState as State, Target};

    fn text() -> Message {
        Message {
            message_id: 1,
            target: Some(Target {
                kind: Some(Kind::UserId(2)),
            }),
            from_id: 2,
            message: "/start".into(),
            accept_seq: Some(1),
            ..Default::default()
        }
    }

    fn frame(tag: u32, body: &[u8]) -> Vec<u8> {
        use prost::encoding::encode_varint;
        let mut bytes = Vec::new();
        encode_varint(u64::from(tag) * 8 + 2, &mut bytes);
        encode_varint(body.len() as u64, &mut bytes);
        bytes.extend_from_slice(body);
        bytes
    }

    fn added(body: &[u8]) -> Vec<u8> {
        frame(1, &frame(1, &frame(1, body)))
    }

    #[test]
    fn baseline_requires_one_supported_reason_without_truncation() {
        assert_eq!(baseline(&[8, 1]), Ok(Reason::Initial));
        assert_eq!(baseline(&[8, 2]), Ok(Reason::Gap));
        for bytes in [
            &[][..],
            &[8],
            &[8, 0],
            &[8, 3],
            &[16, 1],
            &[8, 1, 8, 1],
            &[8, 2, 8, 1],
            &[8, 0x81, 0x80, 0x80, 0x80, 0x10],
        ] {
            assert_eq!(baseline(bytes), Err(RecoveryError::InvalidBaseline));
        }
    }

    #[test]
    fn only_empty_advance_can_skip_delivery() {
        assert_eq!(entry(&[18, 0], 1), Ok(None));
        assert!(entry(&[18, 0], 0).is_err());
        for bytes in [
            &[][..],
            &[18],
            &[18, 1],
            &[18, 2, 8, 1],
            &[18, 0, 18, 0],
            &[26, 0],
            &[10, 0],
            &[10, 2, 26, 0],
            &[10, 2, 10, 0],
            &[10, 2, 0xfa, 7],
        ] {
            assert_eq!(entry(bytes, 1), Err(RecoveryError::InvalidEntry));
        }
    }

    #[test]
    fn preserves_committed_start_and_current_scheduled_body() {
        let mut m = text();
        assert_eq!(entry(&added(&m.encode_to_vec()), 1), Ok(Some(m.clone())));
        m.message_id = i64::MAX;
        m.accept_seq = Some(i64::MAX);
        m.scheduled_state = State::Sent as i32;
        m.schedule_date = Some(1);
        m.message = "edited".into();
        m.edit_date = Some(prost_types::Timestamp {
            seconds: 2,
            nanos: 0,
        });
        m.body_revision = Some(i64::MAX);
        let body = m.encode_to_vec();
        assert_eq!(entry(&added(&body), 1), Ok(Some(m)));
        assert!(entry(&frame(1, &frame(2, &frame(1, &body))), 1).is_err());
    }

    #[test]
    fn rejects_merges_at_every_level() {
        let body = text().encode_to_vec();
        let message = frame(1, &body);
        let update = frame(1, &message);
        let valid = frame(1, &update);
        for bytes in [
            valid.repeat(2),
            [&[18, 0][..], &valid].concat(),
            [valid.as_slice(), &[18, 0]].concat(),
            frame(1, &update.repeat(2)),
            frame(1, &frame(1, &message.repeat(2))),
            added(&[body.as_slice(), &[8, 1]].concat()),
            added(&[body.as_slice(), &[18, 2, 8, 2]].concat()),
            added(&[body.as_slice(), &[0xf8, 7, 1]].concat()),
        ] {
            assert!(entry(&bytes, 1).is_err());
        }
        let rest = Message {
            target: None,
            ..text()
        }
        .encode_to_vec();
        for target in [&[16, 2, 8, 2][..], &[8, 2, 8, 2], &[24, 2, 8, 2], &[8]] {
            assert!(entry(&added(&[rest.as_slice(), &frame(2, target)].concat()), 1).is_err());
        }
    }

    #[test]
    fn rejects_non_incoming_or_uncommitted_bodies() {
        for recipient in [-1, 0, 2] {
            assert!(!incoming(&text(), recipient));
        }
        for id in [-1, 0] {
            assert!(!incoming(
                &Message {
                    message_id: id,
                    ..text()
                },
                1
            ));
            assert!(!incoming(
                &Message {
                    accept_seq: Some(id),
                    ..text()
                },
                1
            ));
            assert!(!incoming(
                &Message {
                    body_revision: Some(id),
                    ..text()
                },
                1
            ));
            assert!(!incoming(
                &Message {
                    from_id: id,
                    target: Some(Target {
                        kind: Some(Kind::UserId(id))
                    }),
                    ..text()
                },
                1
            ));
        }
        for kind in [None, Some(Kind::ChatId(2)), Some(Kind::UserId(3))] {
            assert!(!incoming(
                &Message {
                    target: Some(Target { kind }),
                    ..text()
                },
                1
            ));
        }
        for (state, date) in [
            (State::Pending as i32, Some(1)),
            (State::Sent as i32, None),
            (State::Sent as i32, Some(0)),
            (State::NotScheduled as i32, Some(1)),
            (0, Some(1)),
            (99, None),
        ] {
            assert!(!incoming(
                &Message {
                    scheduled_state: state,
                    schedule_date: date,
                    ..text()
                },
                1
            ));
        }
        for body in [
            Message {
                from_id: 1,
                ..text()
            },
            Message {
                target: None,
                ..text()
            },
            Message {
                accept_seq: None,
                ..text()
            },
            Message {
                ttl_period: 1,
                ..text()
            },
            Message {
                message: " \n".into(),
                ..text()
            },
            Message {
                media: Some(Default::default()),
                ..text()
            },
            Message {
                call_summary: Some(Default::default()),
                ..text()
            },
            Message {
                date: Some(prost_types::Timestamp {
                    seconds: 10,
                    nanos: 1_000_000_000,
                }),
                ..text()
            },
            Message {
                reply_to: Some(proto::MessageReplyHeader {
                    daily_id: Some(8),
                    thread_root_id: 9,
                    ..Default::default()
                }),
                ..text()
            },
            Message {
                album_id: Some(1),
                ..text()
            },
        ] {
            assert_eq!(
                entry(&added(&body.encode_to_vec()), 1),
                Err(RecoveryError::InvalidEntry)
            );
        }
    }
}
