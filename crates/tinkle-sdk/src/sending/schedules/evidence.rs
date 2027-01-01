//! Private sender settlement format. A single authored send has exactly one member.
pub(crate) const SCHEDULE_V1: &[u8] = b"\0S\x01";

#[derive(prost::Message)]
pub(crate) struct Lifecycle {
    #[prost(message, repeated, tag = "1")]
    pub(crate) rows: Vec<Observation>,
}

#[derive(Clone, prost::Message)]
pub(crate) struct Observation {
    #[prost(int64, tag = "1")]
    pub(crate) key: i64,
    #[prost(int64, tag = "2")]
    pub(crate) id: i64,
    #[prost(int64, optional, tag = "3")]
    pub(crate) album: Option<i64>,
    #[prost(int32, tag = "4")]
    pub(crate) state: i32,
    #[prost(message, optional, tag = "5")]
    pub(crate) due: Option<prost_types::Timestamp>,
    #[prost(int64, optional, tag = "6")]
    pub(crate) position: Option<i64>,
}
