use super::*;
use prost::encoding::encode_varint;

const FILE: u64 = 9_007_199_254_740_999;
const UUID: &str = "10203040-1234-4567-89ab-0123456789ab";
const DIGEST: [u8; 32] = [3; 32];

// Equivalent to the old Swift ProtoWire.int/blob writer, independent of message derives.
fn int(tag: u64, value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint(tag << 3, &mut out);
    encode_varint(value, &mut out);
    out
}

fn blob(tag: u64, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint((tag << 3) | 2, &mut out);
    encode_varint(value.len() as u64, &mut out);
    out.extend(value);
    out
}

fn file_info(id: u64, size: u64, mime: &[u8]) -> Vec<u8> {
    [int(1, id), int(2, size), blob(3, &DIGEST), blob(4, mime)].concat()
}

fn image(id: u64, width: u64, height: u64, animated: u64) -> Vec<u8> {
    let metadata = [int(1, width), int(2, height), int(3, animated)].concat();
    blob(
        1,
        &[int(1, id), blob(2, &metadata), blob(3, b"unused preview")].concat(),
    )
}

fn profile_source(format: u64) -> Vec<u8> {
    let metadata = [
        int(1, 1024),
        int(2, 200),
        int(4, format),
        blob(5, &[8, 1, 16, 1]),
    ]
    .concat();
    [int(1, FILE), blob(2, &metadata)].concat()
}

fn assert_v4(key: &str) {
    assert!(tinkle_sdk_schema::sync::session_id(key));
    assert_eq!(key.as_bytes()[14], b'4');
    assert!(matches!(key.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
}

#[test]
fn generated_requests_match_legacy_wire_with_the_generated_keys() {
    let image = image(FILE, 1024, 200, 0);
    for (mime, format) in [(b"image/png".as_slice(), 1), (b"image/webp".as_slice(), 2)] {
        let file_info = file_info(FILE, 50, mime);
        let bytes = PhotoTarget::Profile
            .prepare(&file_info, &image, &DIGEST)
            .unwrap()
            .request(&u64::MAX.to_string())
            .unwrap();
        let request = p::SetProfilePhotoRequest::decode(bytes.as_slice()).unwrap();
        assert_v4(&request.request_id);
        assert_eq!(request.expected_revision, u64::MAX);
        assert_eq!(
            bytes,
            [
                blob(1, &profile_source(format)),
                int(2, u64::MAX),
                blob(3, request.request_id.as_bytes())
            ]
            .concat()
        );
        assert_eq!(
            PhotoTarget::Profile.selector(&bytes).unwrap(),
            blob(1, request.request_id.as_bytes())
        );
    }

    let id = i64::MAX;
    let source = blob(2, &int(1, FILE));
    let file_info = file_info(FILE, 50, b"image/webp");
    let room = PhotoTarget::Room(id);
    let bytes = room
        .prepare(&file_info, &image, &DIGEST)
        .unwrap()
        .request("")
        .unwrap();
    let key = p::EditChatPhotoRequest::decode(bytes.as_slice())
        .unwrap()
        .operation_id;
    assert!(key > 0);
    assert_eq!(
        bytes,
        [int(1, id as u64), source.clone(), int(3, key as u64)].concat()
    );
    assert_eq!(
        room.selector(&bytes).unwrap(),
        [int(1, id as u64), int(2, key as u64)].concat()
    );

    let channel = PhotoTarget::Channel(id);
    let bytes = channel
        .prepare(&file_info, &image, &DIGEST)
        .unwrap()
        .request("")
        .unwrap();
    let key = p::EditPhotoRequest::decode(bytes.as_slice())
        .unwrap()
        .request_id;
    assert_v4(&key);
    assert_eq!(
        bytes,
        [int(1, id as u64), source, blob(3, key.as_bytes())].concat()
    );
    assert_eq!(
        channel.selector(&bytes).unwrap(),
        [int(1, id as u64), blob(2, key.as_bytes())].concat()
    );
}

#[test]
fn legacy_request_bytes_select_the_same_get_and_cancel_keys() {
    let id = i64::MAX as u64;
    let room = [int(1, id), blob(2, &int(1, FILE)), int(3, FILE)].concat();
    let channel = [int(1, id), blob(2, &int(1, FILE)), blob(3, UUID.as_bytes())].concat();
    let profile = [
        blob(1, &profile_source(1)),
        int(2, u64::MAX),
        blob(3, UUID.as_bytes()),
    ]
    .concat();
    assert_eq!(
        PhotoTarget::Room(i64::MAX).selector(&room).unwrap(),
        p::CancelChatPhotoUpdateRequest {
            chat_id: i64::MAX,
            operation_id: FILE as i64
        }
        .encode_to_vec()
    );
    assert_eq!(
        PhotoTarget::Channel(i64::MAX).selector(&channel).unwrap(),
        p::CancelPhotoUpdateRequest {
            channel_id: i64::MAX,
            request_id: UUID.into()
        }
        .encode_to_vec()
    );
    assert_eq!(
        PhotoTarget::Profile.selector(&profile).unwrap(),
        p::CancelProfilePhotoUpdateRequest {
            request_id: UUID.into()
        }
        .encode_to_vec()
    );

    // The old reader did not interpret the source or unknown outer tags during lookup.
    let reordered = [
        blob(3, UUID.as_bytes()),
        blob(45, b"ignored"),
        int(1, id),
        blob(2, &[0xff]),
    ]
    .concat();
    assert_eq!(
        PhotoTarget::Channel(i64::MAX).selector(&channel).unwrap(),
        PhotoTarget::Channel(i64::MAX).selector(&reordered).unwrap()
    );
    assert!(PhotoTarget::Room(17).selector(&room).is_err());
    assert!(PhotoTarget::Channel(17).selector(&channel).is_err());
    assert!(PhotoTarget::Channel(i64::MAX).selector(&room).is_err());
    assert!(PhotoTarget::Profile.selector(&channel).is_err());
}

#[test]
fn invalid_or_ambiguous_retained_selectors_fail_closed() {
    let room = PhotoTarget::Room(42);
    for bytes in [
        [int(1, 42), int(3, 0)].concat(),
        [int(1, 42), int(3, i64::MAX as u64 + 1)].concat(),
        [int(1, 41), int(1, 42), int(3, 7)].concat(),
        [int(1, 42), int(3, 7), int(3, 7)].concat(),
        [int(1, 42), blob(3, b"7")].concat(),
        [int(1, 42), int(3, 7), vec![0x12, 2, 0]].concat(),
        vec![0; MAX_WIRE_BYTES + 1],
    ] {
        assert!(matches!(
            room.selector(&bytes),
            Err(SendError::InvalidRequest)
        ));
    }
    for key in [
        "",
        "00000000-0000-0000-0000-000000000000",
        &UUID.to_uppercase(),
    ] {
        let bytes = [int(2, 1), blob(3, key.as_bytes())].concat();
        assert!(PhotoTarget::Profile.selector(&bytes).is_err());
    }
    assert!(PhotoTarget::Profile
        .selector(&blob(3, UUID.as_bytes()))
        .is_err());
}

#[test]
fn prepared_image_enforces_required_evidence_and_domain_bounds() {
    let profile = PhotoTarget::Profile;
    let room = PhotoTarget::Room(42);
    let info = file_info(FILE, MAX_IMAGE_BYTES, b"image/png");
    let at_bounds = image(FILE, 4096, 4096, 0);
    assert!(profile.prepare(&info, &at_bounds, &DIGEST).is_ok());
    for (id, width, height, animation) in [
        (0, 1, 1, 0),
        (FILE - 1, 1, 1, 0),
        (i64::MAX as u64 + 1, 1, 1, 0),
        (FILE, 0, 1, 0),
        (FILE, 4097, 1, 0),
        (FILE, 1, 4097, 0),
        (FILE, u64::from(u32::MAX) + 2, 1, 0),
        (FILE, 1, 1, 1),
    ] {
        assert!(profile
            .prepare(&info, &image(id, width, height, animation), &DIGEST)
            .is_err());
    }
    for size in [0, MAX_IMAGE_BYTES + 1] {
        assert!(profile
            .prepare(&file_info(FILE, size, b"image/png"), &at_bounds, &DIGEST)
            .is_err());
    }
    for mime in [
        b"image/jpeg".as_slice(),
        b"image/PNG",
        b"",
        b"image/webp;foo=bar",
    ] {
        assert!(profile
            .prepare(&file_info(FILE, 1, mime), &at_bounds, &DIGEST)
            .is_err());
    }
    for digest in [DIGEST[..31].to_vec(), vec![4; 32]] {
        assert!(profile.prepare(&info, &at_bounds, &digest).is_err());
    }
    assert!(profile
        .prepare(&[info.clone(), int(1, FILE)].concat(), &at_bounds, &DIGEST)
        .is_err());
    // Room/channel historically omit both claims; the server still checks the referenced file.
    let peer_info = file_info(FILE, 1, b"");
    assert!(room
        .prepare(&peer_info, &image(FILE, 10_000, 10_000, 1), &DIGEST)
        .is_ok());
    assert!(PhotoTarget::Channel(42)
        .prepare(&peer_info, &image(FILE, 10_000, 10_001, 0), &DIGEST)
        .is_err());
    assert!(PhotoTarget::Room(-1)
        .prepare(&info, &at_bounds, &DIGEST)
        .is_err());
}

#[test]
fn target_and_revision_are_exact_positive_decimals_in_their_own_ranges() {
    assert_eq!(
        PhotoTarget::parse("room", &i64::MAX.to_string()).unwrap(),
        PhotoTarget::Room(i64::MAX)
    );
    assert!(PhotoTarget::parse("profile", "1").is_err());
    assert!(PhotoTarget::parse("chat", "1").is_err());
    assert!(PhotoTarget::parse("channel", "9223372036854775808").is_err());
    let info = file_info(FILE, 1, b"image/png");
    let image = image(FILE, 1, 1, 0);
    let profile = PhotoTarget::Profile
        .prepare(&info, &image, &DIGEST)
        .unwrap();
    for invalid in [
        "",
        "0",
        "01",
        "+1",
        "-1",
        " 1",
        "1\n",
        "１",
        "18446744073709551616",
    ] {
        assert!(PhotoTarget::parse("room", invalid).is_err());
        assert!(profile.request(invalid).is_err());
    }
    assert!(profile.request("9223372036854775808").is_ok());
    for target in [PhotoTarget::Room(1), PhotoTarget::Channel(1)] {
        assert!(target
            .prepare(&info, &image, &DIGEST)
            .unwrap()
            .request("1")
            .is_err());
    }
}
