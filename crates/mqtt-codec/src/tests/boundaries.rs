//! Wire-level boundary regressions: packets that decode structurally but
//! violate a protocol invariant must be rejected.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::{Bytes, BytesMut};
use mqtt_proto::error::{MalformedErrorDetail, ProtoError};
use mqtt_proto::packet::Connect;
use mqtt_proto::properties::PropertyId;
use mqtt_proto::{Packet, ProtocolVersion};
use tokio_util::codec::Decoder;

use crate::{CodecError, MqttCodec, encode_packet};

fn decode(bytes: &[u8], version: ProtocolVersion) -> Result<Option<Packet>, CodecError> {
    let mut buf = BytesMut::from(bytes);
    MqttCodec::with_default_limit(version).decode(&mut buf)
}

#[test]
fn connect_properties_follow_the_embedded_version() {
    // A v3 CONNECT has no property section. A v5-configured codec must still
    // read it with the CONNECT's own level, or the client id shifts into the
    // property length.
    let connect = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V311,
        client_id: "v3-client".into(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: mqtt_proto::properties::Properties::new(),
    });
    let mut buf = BytesMut::new();
    encode_packet(&connect, ProtocolVersion::V311, &mut buf).unwrap();

    let decoded = MqttCodec::with_default_limit(ProtocolVersion::V5)
        .decode(&mut buf)
        .unwrap()
        .unwrap();

    match decoded {
        Packet::Connect(c) => assert_eq!(c.client_id, "v3-client"),
        other => panic!("expected CONNECT, got {other:?}"),
    }
}

#[test]
fn connect_will_flags_require_the_will_flag() {
    // clean_start + Will QoS 1, but the Will flag is clear.
    let bytes = [
        0x10, 0x0d, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x0a, 0x00, 0x3c, 0x00, 0x01, b'c',
    ];

    assert!(matches!(
        decode(&bytes, ProtocolVersion::V311),
        Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnectWillFlagsWithoutWill
        )))
    ));
}

#[test]
fn connack_session_present_requires_success() {
    // v3 CONNACK with Session Present=1 and return code 5 (not authorized).
    let bytes = [0x20, 0x02, 0x01, 0x05];

    assert!(matches!(
        decode(&bytes, ProtocolVersion::V311),
        Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnackSessionPresentWithError
        )))
    ));
}

#[test]
fn publish_qos0_rejects_dup() {
    // 0x38 = PUBLISH with DUP and QoS 0; topic "a", empty payload.
    let bytes = [0x38, 0x03, 0x00, 0x01, b'a'];

    assert!(matches!(
        decode(&bytes, ProtocolVersion::V311),
        Err(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::PublishDupWithQos0
        )))
    ));
}

#[test]
fn v5_property_values_are_range_checked() {
    // CONNACK v5, success reason, one invalid property each.
    let receive_maximum_zero = [0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x00];
    let maximum_qos_two = [0x20, 0x05, 0x00, 0x00, 0x02, 0x24, 0x02];

    let cases: &[(&[u8], PropertyId)] = &[
        (&receive_maximum_zero, PropertyId::ReceiveMaximum),
        (&maximum_qos_two, PropertyId::MaximumQoS),
    ];
    for (bytes, expected) in cases {
        assert!(matches!(
            decode(bytes, ProtocolVersion::V5),
            Err(CodecError::Proto(ProtoError::MalformedProperty(id))) if id == *expected
        ));
    }
}

#[test]
fn oversize_wire_string_is_rejected_atomically() {
    // Client id is a plain wire string, not a property, so it bypasses the
    // Properties invariant and must be checked by the encoder.
    let connect = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V311,
        client_id: "x".repeat(70_000),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: mqtt_proto::properties::Properties::new(),
    });
    let mut buf = BytesMut::new();

    let error = encode_packet(&connect, ProtocolVersion::V311, &mut buf).unwrap_err();

    assert!(matches!(
        error,
        CodecError::Proto(ProtoError::StringTooLong)
    ));
    assert!(
        buf.is_empty(),
        "a failed encode must not write a partial frame"
    );
}

#[test]
fn connect_payload_keeps_binary_password() {
    // Guard against version-probing regressions: a v5 CONNECT with properties
    // and a binary password round-trips through the v5 codec.
    let connect = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "c5".into(),
        clean_start: true,
        keep_alive: 30,
        username: Some("u".into()),
        password: Some(Bytes::from_static(&[0xff, 0x00, 0x7f])),
        will: None,
        props: mqtt_proto::properties::Properties::new(),
    });
    let mut buf = BytesMut::new();
    encode_packet(&connect, ProtocolVersion::V5, &mut buf).unwrap();

    let decoded = MqttCodec::with_default_limit(ProtocolVersion::V5)
        .decode(&mut buf)
        .unwrap()
        .unwrap();

    match decoded {
        Packet::Connect(c) => {
            assert_eq!(c.client_id, "c5");
            assert_eq!(c.password.as_deref(), Some(&[0xff, 0x00, 0x7f][..]));
        }
        other => panic!("expected CONNECT, got {other:?}"),
    }
}
