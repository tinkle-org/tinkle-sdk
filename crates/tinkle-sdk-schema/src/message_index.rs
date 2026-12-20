//! Extract search keys from stored messages without allocating text, media or entity lists.
use crate::{proto::Target, target_key_for};
use prost::Message;

#[derive(Message)]
struct Header {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(message, tag = "2")]
    target: Option<Target>,
    #[prost(message, tag = "4")]
    date: Option<prost_types::Timestamp>,
    #[prost(message, tag = "8")]
    reply: Option<Reply>,
    #[prost(int32, tag = "13")]
    ttl: i32,
    #[prost(int64, optional, tag = "14")]
    sequence: Option<i64>,
    #[prost(int32, tag = "16")]
    schedule: i32,
}

#[derive(Message)]
struct Reply {
    #[prost(int64, tag = "3")]
    root: i64,
}

/// Query keys only. A matching index entry is not evidence of root visibility.
pub struct MessageIndex {
    pub thread_root: Option<i64>,
    pub sent_at: Option<(i64, i32)>,
}

pub fn extract(target: &str, id: i64, seq: Option<i64>, bytes: &[u8]) -> Option<MessageIndex> {
    let header = Header::decode(bytes).ok()?;
    if header.id != id || id <= 0 || target_key_for(&header.target?.kind?) != target {
        return None;
    }
    let sent_at = header.date.filter(|t| {
        matches!(seq, Some(1..))
            && header.sequence == seq
            && header.ttl == 0
            && matches!(header.schedule, 0 | 1 | 3)
            && (0..1_000_000_000).contains(&t.nanos)
            && (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
    });
    Some(MessageIndex {
        thread_root: header.reply.map(|r| r.root).filter(|&root| root > 0),
        sent_at: sent_at.map(|t| (t.seconds, t.nanos)),
    })
}
