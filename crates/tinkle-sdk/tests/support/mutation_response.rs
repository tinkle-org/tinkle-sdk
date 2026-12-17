//! Raw protobuf fixtures: generated encoders cannot emit duplicate singular fields.
use prost::encoding::{encode_key, encode_varint, WireType};

pub fn message(tag: u32, body: impl AsRef<[u8]>) -> Vec<u8> {
    let body = body.as_ref();
    let mut wire = Vec::new();
    encode_key(tag, WireType::LengthDelimited, &mut wire);
    encode_varint(body.len() as u64, &mut wire);
    wire.extend_from_slice(body);
    wire
}

pub fn scalar(tag: u32, value: u64) -> Vec<u8> {
    let mut wire = Vec::new();
    encode_key(tag, WireType::Varint, &mut wire);
    encode_varint(value, &mut wire);
    wire
}

pub fn joined(parts: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    parts.into_iter().flatten().collect()
}
