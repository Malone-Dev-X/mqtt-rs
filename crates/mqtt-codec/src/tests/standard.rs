use bytes::BytesMut;
use mqtt_proto::packet::Connect;
use mqtt_proto::{Packet, ProtocolVersion};

fn frame(first: u8, body: &[u8], version: ProtocolVersion) -> Result<Packet, crate::CodecError> {
    let mut wire = BytesMut::from(&[first, body.len() as u8][..]);
    wire.extend_from_slice(body);
    crate::decode::decode_frame(&mut wire, version, 4096)?.ok_or(crate::CodecError::Truncated)
}

fn v5(first: u8, body: &[u8]) -> Result<Packet, crate::CodecError> {
    frame(first, body, ProtocolVersion::V5)
}

#[test]
fn zero_required_flags_are_enforced() {
    for (header, body) in [
        (0xc1, vec![]),
        (0xd8, vec![]),
        (0xe1, vec![]),
        (0xf1, vec![]),
        (0x21, vec![0, 0, 0]),
        (0x41, vec![0, 1]),
    ] {
        assert!(v5(header, &body).is_err(), "header={header:x}");
    }
}

#[test]
fn will_properties_have_their_own_allowed_set() {
    let connect = |id: u8| {
        let body = vec![
            0, 4, b'M', b'Q', b'T', b'T', 5, 6, 0, 0, 0, 0, 1, b'c', 5, id, 0, 0, 0, 1, 0, 1, b'a',
            0, 0,
        ];
        v5(0x10, &body)
    };
    assert!(connect(0x18).is_ok()); // Will Delay Interval
    assert!(connect(0x11).is_err()); // Session Expiry belongs to CONNECT
}

// Literal sets from OASIS MQTT 5.0 and the per-packet reason tables.
#[test]
fn reason_tables_accept_only_the_standard_wire_values() {
    let tables: &[(u8, &[u8])] = &[
        (
            0x20,
            &[
                0, 0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8c, 0x90,
                0x95, 0x97, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9f,
            ],
        ),
        (0x40, &[0, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99]),
        (0x50, &[0, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99]),
        (0x62, &[0, 0x92]),
        (0x70, &[0, 0x92]),
        (
            0x90,
            &[
                0, 1, 2, 0x80, 0x83, 0x87, 0x8f, 0x91, 0x97, 0x9e, 0xa1, 0xa2,
            ],
        ),
        (0xb0, &[0, 0x11, 0x80, 0x83, 0x87, 0x8f, 0x91]),
        (
            0xe0,
            &[
                0, 4, 0x80, 0x81, 0x82, 0x83, 0x87, 0x89, 0x8b, 0x8c, 0x8d, 0x8e, 0x8f, 0x90, 0x93,
                0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f, 0xa0, 0xa1,
                0xa2,
            ],
        ),
        (0xf0, &[0, 0x18, 0x19]),
    ];
    let mut differences = Vec::new();
    for &(header, allowed) in tables {
        for code in 0..=u8::MAX {
            let body = match header {
                0x20 => vec![0, code, 0],
                0x90 | 0xb0 => vec![0, 1, 0, code],
                0xe0 | 0xf0 => vec![code, 0],
                _ => vec![0, 1, code, 0],
            };
            let result = v5(header, &body);
            if result.is_ok() != allowed.contains(&code) {
                differences.push((header, code, result.is_ok()));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "(header, reason, accepted): {differences:x?}"
    );
}

#[test]
fn disconnect_with_will_keeps_its_wire_reason() -> Result<(), crate::CodecError> {
    let Packet::Disconnect(packet) = v5(0xe0, &[4, 0])? else {
        panic!("wrong packet")
    };
    assert_eq!(packet.reason as u8, 4);
    Ok(())
}

#[test]
fn connack_accepts_response_information_and_capability_properties() {
    assert!(
        v5(
            0x20,
            &[0, 0, 10, 0x1a, 0, 1, b'r', 0x28, 1, 0x29, 1, 0x2a, 1]
        )
        .is_ok()
    );
    assert!(v5(0x20, &[0, 0, 2, 0x19, 1]).is_err());
}

#[test]
fn subscription_identifier_is_subscribe_only_and_single_nonzero() {
    for (header, body) in [
        (0x90, vec![0, 1, 2, 0x0b, 1, 0]),
        (0xa2, vec![0, 1, 2, 0x0b, 1, 0, 1, b'a']),
        (0x82, vec![0, 1, 4, 0x0b, 1, 0x0b, 2, 0, 1, b'a', 0]),
        (0x82, vec![0, 1, 2, 0x0b, 0, 0, 1, b'a', 0]),
    ] {
        assert!(
            v5(header, &body).is_err(),
            "header={header:x}, body={body:x?}"
        );
    }
    assert!(v5(0x82, &[0, 1, 2, 0x0b, 1, 0, 1, b'a', 0]).is_ok());
}

#[test]
fn every_boolean_property_rejects_two_before_conversion() {
    for id in [0x01, 0x17, 0x19, 0x25, 0x28, 0x29, 0x2a] {
        assert!(
            crate::decode::properties_from_bytes(&[2, id, 2]).is_err(),
            "id={id:x}"
        );
    }
}

#[test]
fn packet_bodies_must_be_completely_consumed_in_every_version() {
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        for header in [0xc0, 0xd0] {
            assert!(frame(header, &[0xff], version).is_err());
        }
        if version != ProtocolVersion::V5 {
            assert!(frame(0xe0, &[0], version).is_err());
            assert!(frame(0x40, &[0, 1, 0], version).is_err());
        }
    }
    assert!(v5(0xf0, &[0, 0, 0xff]).is_err());
    assert!(v5(0x40, &[0, 1, 0, 0, 0xff]).is_err());
}

#[test]
fn auth_data_uses_the_authentication_data_property_without_a_payload()
-> Result<(), crate::CodecError> {
    let Packet::Auth(packet) = v5(0xf0, &[0x18, 5, 0x16, 0, 2, 0xaa, 0xbb])? else {
        panic!("wrong packet")
    };
    assert_eq!(packet.data.as_ref(), &[0xaa, 0xbb]);
    Ok(())
}

#[test]
fn password_without_username_is_rejected_before_mqtt5() {
    use tokio_util::codec::Decoder;
    for version in [ProtocolVersion::V31, ProtocolVersion::V311] {
        let mut connect = Connect::new(version, "c");
        connect.password = Some(bytes::Bytes::from_static(b"pw"));
        let mut wire = BytesMut::new();
        crate::encode_packet(&Packet::Connect(connect), version, &mut wire).unwrap();
        let mut codec = crate::MqttCodec::with_default_limit(version);
        let result = codec.decode(&mut wire);
        assert!(
            matches!(
                result,
                Err(crate::CodecError::Proto(
                    mqtt_proto::error::ProtoError::Malformed(
                        mqtt_proto::error::MalformedErrorDetail::ConnectPasswordWithoutUsername
                    )
                ))
            ),
            "version={version:?}, result={result:?}"
        );
    }
    let mut connect = Connect::new(ProtocolVersion::V5, "c");
    connect.password = Some(bytes::Bytes::from_static(b"pw"));
    let mut wire = BytesMut::new();
    crate::encode_packet(&Packet::Connect(connect), ProtocolVersion::V5, &mut wire).unwrap();
    let mut codec = crate::MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(matches!(
        codec.decode(&mut wire).unwrap(),
        Some(Packet::Connect(c)) if c.username.is_none() && c.password.is_some()
    ));
}

#[test]
fn empty_subscription_payloads_and_reserved_retain_handling_are_rejected() {
    for (header, body) in [
        (0x82, vec![0, 1, 0]),
        (0xa2, vec![0, 1, 0]),
        (0x90, vec![0, 1, 0]),
        (0xb0, vec![0, 1, 0]),
        (0x82, vec![0, 1, 0, 0, 1, b'a', 0x30]),
        (
            0x82,
            vec![
                0, 1, 0, 0, 10, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'g', b'/', b'a', 4,
            ],
        ),
    ] {
        assert!(
            v5(header, &body).is_err(),
            "header={header:x}, body={body:x?}"
        );
    }
}
