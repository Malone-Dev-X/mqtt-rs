//! cargo-fuzz target: exercise codec decoding with arbitrary bytes (no panics; fuzz smoke test).
#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use mqtt_codec::decode_frame;
use mqtt_proto::ProtocolVersion;

fuzz_target!(|data: &[u8]| {
    // Arbitrary input must not panic; a typed error or `Ok(None)` is a valid outcome.
    for version in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let mut src = BytesMut::from(data);
        let _ = decode_frame(&mut src, version, 1 << 20);
    }
});
