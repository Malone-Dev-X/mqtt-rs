use super::*;

#[test]
fn b64_roundtrip() {
    let data: Vec<u8> = b"\x00\x01\x02\x03\x04\x05".to_vec();
    let enc = b64_encode(&data);
    assert!(b64_decode(&enc).is_ok_and(|d| d == data));
    // Cover one-byte and two-byte padding boundaries.
    assert!(b64_decode(&b64_encode(b"a")).is_ok_and(|d| d == b"a".to_vec()));
    assert!(b64_decode(&b64_encode(b"ab")).is_ok_and(|d| d == b"ab".to_vec()));
}

#[test]
fn hex_roundtrip() {
    let data: Vec<u8> = [0u8, 0x01, 0xff].to_vec();
    let enc = hex_encode(&data);
    assert!(decode_payload(&enc, &Format::Hex).is_ok_and(|d| d == data));
}

#[test]
fn bad_base64_rejected() {
    assert!(b64_decode("@@@@").is_err());
}

#[test]
fn format_from_str() {
    assert!(matches!("json".parse::<Format>(), Ok(Format::Json)));
    assert!("nope".parse::<Format>().is_err());
}
