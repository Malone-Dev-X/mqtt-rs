use super::*;

fn assert_wire(version: ProtocolVersion, wire: &[u8]) {
    let mut input = BytesMut::from(wire);
    let packet = decode_frame(&mut input, version, u32::MAX)
        .unwrap()
        .unwrap();
    let mut output = BytesMut::from(&b"prefix"[..]);
    encode_packet(&packet, version, &mut output).unwrap();
    assert_eq!(&output[..6], b"prefix");
    assert_eq!(&output[6..], wire);
}

#[test]
fn packet_families_keep_complete_v3_and_v5_wire_bytes() {
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        for wire in [
            &[0x40, 2, 0, 7][..],
            &[0x50, 2, 0, 7],
            &[0x62, 2, 0, 7],
            &[0x70, 2, 0, 7],
            &[0xc0, 0],
            &[0xd0, 0],
            &[0xe0, 0],
        ] {
            assert_wire(version, wire);
        }
        if version == ProtocolVersion::V5 {
            for wire in [
                &[0x20, 3, 0, 0, 0][..],
                &[0x3d, 7, 0, 1, b'a', 0, 7, 0, b'x'],
                &[0x82, 7, 0, 7, 0, 0, 1, b'a', 0x1d],
                &[0x90, 4, 0, 7, 0, 1],
                &[0xa2, 6, 0, 7, 0, 0, 1, b'a'],
                &[0xb0, 4, 0, 7, 0, 0],
                &[0xf0, 2, 0x18, 0],
                &[
                    0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 1, b'a',
                ],
            ] {
                assert_wire(version, wire);
            }
        } else {
            for wire in [
                &[0x20, 2, 0, 0][..],
                &[0x3d, 6, 0, 1, b'a', 0, 7, b'x'],
                &[0x82, 6, 0, 7, 0, 1, b'a', 1],
                &[0x90, 3, 0, 7, 1],
                &[0xa2, 5, 0, 7, 0, 1, b'a'],
                &[0xb0, 2, 0, 7],
            ] {
                assert_wire(version, wire);
            }
        }
    }
    assert_wire(
        ProtocolVersion::V311,
        b"\x10\x0d\x00\x04MQTT\x04\x02\x00\x00\x00\x01a",
    );
    assert_wire(
        ProtocolVersion::V31,
        b"\x10\x0f\x00\x06MQIsdp\x03\x02\x00\x00\x00\x01a",
    );
}

#[test]
fn encode_failure_leaves_destination_unchanged() {
    let packet = Packet::Publish(Publish {
        topic: TopicName::new("a").unwrap(),
        packet_id: None,
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: Bytes::from_static(b"x"),
        props: Properties::new(),
    });
    for version in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let mut output = BytesMut::from(&b"prefix"[..]);
        assert!(matches!(
            encode_packet(&packet, version, &mut output),
            Err(CodecError::Proto(mqtt_proto::ProtoError::Malformed(
                mqtt_proto::MalformedErrorDetail::PublishPacketIdRequired
            )))
        ));
        assert_eq!(output.as_ref(), b"prefix");
    }
}

#[test]
fn auth_explicit_property_takes_precedence_over_convenience_data() {
    let mut props = Properties::new();
    props
        .insert(Property::AuthenticationData(Bytes::from_static(b"p")))
        .unwrap();
    let packet = Packet::Auth(Auth {
        reason: ReasonCode::ContinueAuthentication,
        props,
        data: Bytes::from_static(b"ignored"),
    });
    let mut output = BytesMut::new();
    encode_packet(&packet, ProtocolVersion::V5, &mut output).unwrap();
    assert_eq!(output.as_ref(), &[0xf0, 6, 0x18, 4, 0x16, 0, 1, b'p']);
}
