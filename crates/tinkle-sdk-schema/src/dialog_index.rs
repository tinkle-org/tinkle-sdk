//! Relational keys only. Skip drafts, notifications and other owner fields.
use crate::proto::{target::Kind, Target};
use prost::Message;

#[derive(Message)]
struct Header {
    #[prost(message, tag = "1")]
    target: Option<Target>,
    #[prost(int64, tag = "7")]
    space_id: i64,
}

/// A malformed or mismatched retained row does not establish default-space membership.
pub fn space(kind: &str, id: i64, bytes: &[u8]) -> Option<i64> {
    let header = Header::decode(bytes).ok()?;
    let peer = match (kind, header.target?.kind?) {
        ("user", Kind::UserId(peer)) | ("room" | "chat", Kind::ChatId(peer)) => peer,
        _ => return None,
    };
    (id > 0 && id == peer && header.space_id >= 0).then_some(header.space_id)
}
