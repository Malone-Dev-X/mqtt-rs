use super::*;

#[test]
fn decode_bytes_reuses_input_payload_storage() {
    let payload = Bytes::from(vec![0x5a; 1024]);
    let publish = Publish::new(TopicName::new("a/b").unwrap(), payload, QoS::AtLeastOnce)
        .packet_id(Some(PacketId(7)));
    let mut wire = BytesMut::new();
    encode_packet(&Packet::Publish(publish), ProtocolVersion::V5, &mut wire).unwrap();
    let payload_ptr = wire.as_ptr() as usize + wire.len() - 1024;
    let mut input = wire.freeze();
    let Some(Packet::Publish(decoded)) = decode_bytes(&mut input, ProtocolVersion::V5).unwrap()
    else {
        panic!("expected PUBLISH");
    };
    assert_eq!(decoded.payload.as_ptr() as usize, payload_ptr);
    assert!(input.is_empty());
}

#[test]
fn decode_bytes_incomplete_and_malformed_leave_input_unchanged() {
    let complete = [0x30, 11, 0, 3, b'a', b'/', b'b', 0, 1, b'o', b'k'];
    let mut partial = Bytes::copy_from_slice(&complete[..complete.len() - 1]);
    let original = partial.clone();
    assert!(
        decode_bytes(&mut partial, ProtocolVersion::V5)
            .unwrap()
            .is_none()
    );
    assert_eq!(partial, original);

    let mut trailing = Bytes::from_static(&[0xc0, 0, 0xff]);
    let Some(Packet::Pingreq) = decode_bytes(&mut trailing, ProtocolVersion::V5).unwrap() else {
        panic!("expected PINGREQ");
    };
    assert_eq!(trailing.as_ref(), &[0xff]);
    let mut malformed = Bytes::from_static(&[0xc1, 0]);
    let original = malformed.clone();
    assert!(decode_bytes(&mut malformed, ProtocolVersion::V5).is_err());
    assert_eq!(malformed, original);
}

#[test]
fn encode_failure_after_partial_body_keeps_destination_unchanged() {
    let connect = Connect::new(ProtocolVersion::V5, "client")
        .credentials("x".repeat(65_536), Bytes::from_static(b"p"));
    let mut output = BytesMut::from(&b"prefix"[..]);
    assert!(encode_packet(&Packet::Connect(connect), ProtocolVersion::V5, &mut output).is_err());
    assert_eq!(output.as_ref(), b"prefix");
}

fn assert_length_matches(packet: &Packet, version: ProtocolVersion) {
    let mut encoded = BytesMut::new();
    let encode_result = encode_packet(packet, version, &mut encoded);
    let len_result = crate::encoded_packet_len(packet, version);
    match (encode_result, len_result) {
        (Ok(()), Ok(len)) => assert_eq!(len, encoded.len(), "{packet:?} {version:?}"),
        (Err(encode_error), Err(len_error)) => {
            assert_eq!(
                format!("{encode_error:?}"),
                format!("{len_error:?}"),
                "{packet:?} {version:?}"
            );
        }
        (encode_result, len_result) => {
            panic!(
                "length/encode mismatch for {packet:?} {version:?}: {encode_result:?} vs {len_result:?}"
            );
        }
    }
}

#[test]
fn encoded_packet_len_matches_encoding_for_every_packet_family()
-> Result<(), Box<dyn std::error::Error>> {
    let mut props = Properties::new();
    props
        .insert(Property::UserProp(UserProperty::new("k", "v").unwrap()))
        .unwrap();
    let publish = Publish::new(
        TopicName::new("a/b").unwrap(),
        Bytes::from_static(b"payload"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(7)))
    .props(props.clone());
    let packets = [
        Packet::Connect(Connect::new(ProtocolVersion::V5, "client")),
        Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Publish(publish),
        Packet::Puback(Puback {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Pubrec(Pubrec {
            packet_id: PacketId(2),
            reason: ReasonCode::UnspecifiedError,
            props: Properties::new(),
        }),
        Packet::Pubrel(Pubrel {
            packet_id: PacketId(3),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(4),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }),
        Packet::Subscribe(Subscribe {
            packet_id: PacketId(5),
            requests: vec![SubRequest {
                filter: TopicFilter::new("a/+/c")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(9),
            }],
            props: props.clone(),
        }),
        Packet::Suback(Suback {
            packet_id: PacketId(5),
            entries: vec![SubackEntry {
                reason: ReasonCode::GrantedQoS1,
            }],
            props: props.clone(),
        }),
        Packet::Unsubscribe(Unsubscribe {
            packet_id: PacketId(6),
            filters: vec![TopicFilter::new("a/#")?],
            props: props.clone(),
        }),
        Packet::Unsuback(Unsuback {
            packet_id: PacketId(6),
            entries: vec![mqtt_proto::packet::UnsubackReason {
                reason: ReasonCode::Success,
            }],
            props: props.clone(),
        }),
        Packet::Pingreq,
        Packet::Pingresp,
        Packet::Disconnect(Disconnect {
            reason: ReasonCode::UnspecifiedError,
            props: props.clone(),
        }),
        Packet::Auth(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props: props.clone(),
            data: Bytes::from_static(b"proof"),
        }),
    ];
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        for packet in &packets {
            assert_length_matches(packet, version);
        }
    }
    Ok(())
}

#[test]
fn encoded_packet_len_matches_encoding_errors() {
    let missing_id = Packet::Publish(Publish::new(
        TopicName::new("a").unwrap(),
        Bytes::from_static(b"x"),
        QoS::AtLeastOnce,
    ));
    let long_auth = Packet::Connect(
        Connect::new(ProtocolVersion::V5, "client")
            .credentials("x".repeat(65_536), Bytes::from_static(b"p")),
    );
    let invalid_auth_v3 = Packet::Auth(Auth {
        reason: ReasonCode::Success,
        props: Properties::new(),
        data: Bytes::new(),
    });
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        assert_length_matches(&missing_id, version);
        assert_length_matches(&long_auth, version);
        assert_length_matches(&invalid_auth_v3, version);
    }
}
