#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use mqtt_proto::properties::{Properties, Property, PropertyId, UserProperty};
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::{TopicFilter, TopicName};

fn rt5(p: Packet) -> Packet {
    let mut buf = BytesMut::new();
    encode_packet(&p, ProtocolVersion::V5, &mut buf).expect("encode v5");
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    codec
        .decode(&mut buf)
        .expect("decode v5")
        .expect("frame v5")
}
fn rt3(p: Packet) -> Packet {
    let mut buf = BytesMut::new();
    encode_packet(&p, ProtocolVersion::V311, &mut buf).expect("encode v3");
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
    codec
        .decode(&mut buf)
        .expect("decode v3")
        .expect("frame v3")
}

/// All 15 v5 variants, empty properties: cover per-packet field encoding/decoding.
mod decode_errors;
mod edge_paths;
mod robustness;
mod roundtrip;
