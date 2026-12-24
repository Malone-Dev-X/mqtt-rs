use super::*;
use mqtt_proto::{MalformedErrorDetail, ProtoError};

#[test]
fn connect_uses_its_wire_version_before_configured_dialect() {
    let wire = [
        0x10, 19, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 5, 0x11, 0, 0, 0, 1, 0, 1, b'a',
    ];
    for configured in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        let mut input = BytesMut::from(wire.as_slice());
        let Some(Packet::Connect(connect)) =
            decode_frame(&mut input, configured, u32::MAX).unwrap()
        else {
            panic!("expected CONNECT");
        };
        assert_eq!(connect.protocol_version, ProtocolVersion::V5);
        assert_eq!(connect.client_id, "a");
        assert!(!connect.props.is_empty());
        assert!(input.is_empty());
    }
}

#[test]
fn connect_reserved_flag_precedes_will_qos_and_missing_fields() {
    let mut input = BytesMut::from(&b"\x10\x08\x00\x04MQTT\x05\x19\xd0\x00"[..]);
    let error = decode_frame(&mut input, ProtocolVersion::V5, u32::MAX).unwrap_err();
    assert!(matches!(
        error,
        CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::ConnectReservedFlag
        ))
    ));
    assert_eq!(input.as_ref(), &[0xd0, 0]);
}

#[test]
fn publish_empty_topic_requires_v5_alias_and_consumes_only_its_frame() {
    let wire = [0x30, 7, 0, 0, 3, 0x23, 0, 1, b'x', 0xd0, 0];
    let mut input = BytesMut::from(wire.as_slice());
    let Some(Packet::Publish(publish)) =
        decode_frame(&mut input, ProtocolVersion::V5, u32::MAX).unwrap()
    else {
        panic!("expected PUBLISH");
    };
    assert!(publish.topic.as_str().is_empty());
    assert_eq!(publish.payload.as_ref(), b"x");
    assert_eq!(input.as_ref(), &[0xd0, 0]);

    for version in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let mut input = BytesMut::from(&[0x30, 3, 0, 0, 0][..]);
        assert!(matches!(
            decode_frame(&mut input, version, u32::MAX),
            Err(CodecError::Proto(ProtoError::InvalidTopicLayer(topic))) if topic.is_empty()
        ));
    }
}

#[test]
fn empty_subscription_requests_fail_after_valid_packet_id_and_properties() {
    for header in [0x82, 0x90, 0xa2] {
        let mut input = BytesMut::from(&[header, 3, 0, 1, 0, 0xd0, 0][..]);
        assert!(matches!(
            decode_frame(&mut input, ProtocolVersion::V5, u32::MAX),
            Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::EmptySubscriptionPayload
            )))
        ));
        assert_eq!(input.as_ref(), &[0xd0, 0]);
    }
}

#[test]
fn incomplete_connect_keeps_input_and_failed_decode_bytes_keeps_original() {
    let wire = b"\x10\x08\x00\x04MQTT\x05\x19";
    let mut partial = BytesMut::from(&wire[..wire.len() - 1]);
    let original = partial.clone();
    assert!(
        decode_frame(&mut partial, ProtocolVersion::V5, u32::MAX)
            .unwrap()
            .is_none()
    );
    assert_eq!(partial, original);

    let mut complete = Bytes::copy_from_slice(wire);
    let original = complete.clone();
    assert!(decode_bytes(&mut complete, ProtocolVersion::V5).is_err());
    assert_eq!(complete, original);
}
