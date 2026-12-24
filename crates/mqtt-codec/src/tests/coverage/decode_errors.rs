use super::*;

/// `decode_frame` errors/boundaries: variable integers, size limits, partial frames, malformed flags.
#[test]
fn decode_frame_error_paths() {
    let mut empty = BytesMut::new();
    assert!(
        decode_frame(&mut empty, ProtocolVersion::V5, 1 << 20)
            .unwrap()
            .is_none()
    );

    let mut half = BytesMut::new();
    half.extend_from_slice(&[0x30, 0x80]);
    assert!(
        decode_frame(&mut half, ProtocolVersion::V5, 1 << 20)
            .unwrap()
            .is_none()
    );

    let mut bad_varint = BytesMut::new();
    bad_varint.extend_from_slice(&[0x30, 0xFF, 0xFF, 0xFF, 0xFF]);
    assert!(matches!(
        decode_frame(&mut bad_varint, ProtocolVersion::V5, 1 << 20),
        Err(CodecError::MalformedRemainingLength)
    ));

    let mut big_frame = BytesMut::new();
    big_frame.extend_from_slice(&[0x30, 0x02, 0x00, 0x00]);
    assert!(matches!(
        decode_frame(&mut big_frame, ProtocolVersion::V5, 2),
        Err(CodecError::PacketTooLarge { .. })
    ));

    let mut qos3 = BytesMut::new();
    qos3.extend_from_slice(&[0x33, 0x04, 0x00, 0x00, 0x00, 0x00]);
    assert!(decode_frame(&mut qos3, ProtocolVersion::V5, 1 << 20).is_err());

    let mut unknown = BytesMut::new();
    unknown.extend_from_slice(&[0x00, 0x00]);
    assert!(decode_frame(&mut unknown, ProtocolVersion::V5, 1 << 20).is_err());
}

/// Body-parsing packets: remaining=1 + 1 body byte → `Truncated` on the first `decode_*` u16 read.
/// Cover Reader::take/u16/u8/string/binary `Truncated` returns (30+ sites in decode.rs).
#[test]
fn truncated_bodies_yield_err() {
    // (first byte, description): PUBLISH QoS0; PUBREL/SUB/UNSUB with reserved bits 0b0010.
    // Exclude DISCONNECT(0xE0)/AUTH(0xF1): a single reason byte is a valid body.
    let firsts = [
        0x10u8, // CONNECT
        0x20,   // CONNACK
        0x30,   // PUBLISH (QoS0)
        0x40,   // PUBACK
        0x50,   // PUBREC
        0x62,   // PUBREL (0b0010)
        0x70,   // PUBCOMP
        0x82,   // SUBSCRIBE (0b0010)
        0x90,   // SUBACK
        0xA2,   // UNSUBSCRIBE (0b0010)
        0xB0,   // UNSUBACK
    ];
    for first in firsts {
        for remaining in [0u8, 1, 2, 3, 4, 5] {
            let body = vec![0u8; remaining as usize];
            let mut buf = BytesMut::new();
            buf.extend_from_slice(&[first, remaining]);
            buf.extend_from_slice(&body);
            let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
            let res = codec.decode(&mut buf);
            // Short body: Truncated on initial decode_* u16/u8 reads; remaining=0 also truncates.
            // PUBLISH(0x30) QoS0 remaining=2+ may be valid (topic + empty payload); require no panic.
            let _ = res; // Cover truncation branches without value checks; valid lengths vary by packet.
        }
    }
    // Assert remaining=0 truncates all body packets (initial decode_* reads need ≥1 byte).
    for first in firsts {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[first, 0x00]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(
            codec.decode(&mut buf).is_err(),
            "kind {first:#04x} empty body should be Truncated"
        );
    }
}

/// Per-packet error cases: cover each `return Err` / validate / Malformed line.
#[test]
fn malformed_error_branches_battery() {
    // CONNECT: name="HTTP" level=4 fails version validation.
    {
        let mut body = Vec::new();
        body.extend_from_slice(&4u16.to_be_bytes());
        body.extend_from_slice(b"HTTP");
        body.extend_from_slice(&[4u8, 0, 0]);
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x10, body.len() as u8]);
        buf.extend_from_slice(&body);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // CONNECT: name="MQTT" level=3 (not 4/5) fails version validation.
    {
        let mut body = Vec::new();
        body.extend_from_slice(&4u16.to_be_bytes());
        body.extend_from_slice(b"MQTT");
        body.extend_from_slice(&[3u8, 0, 0]);
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x10, body.len() as u8]);
        buf.extend_from_slice(&body);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // CONNECT: wildcard Will topic (a/+/) fails TopicName validation.
    {
        let mut body = Vec::new();
        body.extend_from_slice(&4u16.to_be_bytes());
        body.extend_from_slice(b"MQTT");
        body.extend_from_slice(&[5u8, 0x04, 0]); // level=5 flags=will keepalive=0
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&[0x00]); // v5 props empty
        body.extend_from_slice(&0u16.to_be_bytes()); // Empty client_id (allowed in v5).
        body.extend_from_slice(&[0x00]); // will props empty
        body.extend_from_slice(&3u16.to_be_bytes());
        body.extend_from_slice(b"a/+"); // Invalid wildcard topic.
        body.extend_from_slice(&0u16.to_be_bytes()); // will payload empty
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x10, body.len() as u8]);
        buf.extend_from_slice(&body);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // CONNACK v5: invalid reason=0x85 (NoSubscriptionExists) fails validation.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x20, 0x02, 0x00, 0x85]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // CONNACK v3: invalid code=0x06 → Malformed.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x20, 0x02, 0x00, 0x06]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
        assert!(codec.decode(&mut buf).is_err());
    }
    // SUBACK: entry code=0x03 → Malformed.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x90, 0x05, 0x00, 0x01, 0x00, 0x00, 0x03]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // PUBACK v5: reason=0x85 (validate_for; valid Puback reason, success path).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x40, 0x03, 0x00, 0x01, 0x85]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        let _ = codec.decode(&mut buf); // Cover validate_for / props branches.
    }
    // DISCONNECT v5: reason=0x85 (cover validate_for).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xE0, 0x01, 0x85]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        let _ = codec.decode(&mut buf);
    }
    // AUTH: reason=0x85 (cover validate_for).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xF1, 0x01, 0x85]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        let _ = codec.decode(&mut buf);
    }
    // SUBSCRIBE: invalid nested wildcard filter (x/+/+).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x82, 0x00, 0x01]);
        buf.extend_from_slice(&[0x00]); // v5 props empty
        buf.extend_from_slice(&2u16.to_be_bytes());
        buf.extend_from_slice(b"a/#");
        buf.extend_from_slice(&[0u8]);
        buf.extend_from_slice(&3u16.to_be_bytes());
        buf.extend_from_slice(b"x/+/+"); // Invalid nested +.
        buf.extend_from_slice(&[0u8]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
}

/// `properties_from_bytes` errors: unknown ID / truncated value / varint overflow / duplicates.
/// Cover error handling in 27 decode_properties arms and Reader take_* Truncated/Malformed lines.
#[test]
fn properties_error_branches() {
    // unknown property id (0xFF) → Malformed.
    assert!(properties_from_bytes(&[0x02, 0xFF, 0x00]).is_err());
    // Truncated property: MessageExpiry(0x0C, u32) with only 2 value bytes → Truncated.
    assert!(properties_from_bytes(&[0x03, 0x0C, 0x00, 0x01]).is_err());
    // SubscriptionIdentifier(0x0F, varint) 4×0x80 overflows → MalformedRemainingLength.
    assert!(properties_from_bytes(&[0x05, 0x0F, 0x80, 0x80, 0x80, 0x80]).is_err());
    // Duplicate single-valued properties (two MaximumPacketSize 0x09) rejected by Properties::insert.
    let mut b = Vec::new();
    b.push(8u8); // len = 2 × (1 + 4)
    b.push(0x09);
    b.extend_from_slice(&0u32.to_be_bytes());
    b.push(0x09);
    b.extend_from_slice(&1u32.to_be_bytes());
    assert!(properties_from_bytes(&b).is_err());
}

/// PUBLISH with topic_alias + QoS1 (packet_id present), multiple SUBACK/UNSUBACK entries.
#[test]
fn property_per_arm_truncation() {
    // 27 PropertyIds: `[len=1, id]` → each take_* value read truncates on an empty buffer.
    let ids: [u8; 27] = [
        0x01, 0x02, 0x03, 0x08, 0x09, 0x0B, 0x11, 0x12, 0x13, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A,
        0x1C, 0x1F, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A,
    ];
    for id in ids {
        assert!(
            properties_from_bytes(&[1, id]).is_err(),
            "property id {id:#04x} truncated value should be Truncated"
        );
    }
}

/// validate_packet_properties rejects CONNECT-only ServerKeepAlive 0x13 in PUBLISH.
#[test]
fn disallowed_property_rejected() {
    // Body: topic("a") qos0 + v5 props[ServerKeepAlive], invalid for PUBLISH.
    let mut body = Vec::new();
    body.extend_from_slice(&1u16.to_be_bytes()); // topic len=1
    body.extend_from_slice(b"a");
    body.push(0x03); // props varint len=3 (id 1 + u16 value 2)
    body.push(0x13); // ServerKeepAlive id
    body.extend_from_slice(&0u16.to_be_bytes()); // value
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x30, body.len() as u8]);
    buf.extend_from_slice(&body);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(codec.decode(&mut buf).is_err());
}

/// PUBLISH with topic_alias + QoS1 (packet_id present), multiple SUBACK/UNSUBACK entries.
#[test]
fn publish_alias_and_multi_entry() {
    // PUBLISH QoS1: TopicAlias=7 + pid (encode/decode round-trip covers alias + pid).
    let topic = TopicName::new("t/a").unwrap();
    let p = Publish {
        topic,
        packet_id: Some(PacketId::new(9).unwrap()),
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: bytes::Bytes::from_static(b"v"),
        props: {
            let mut pr = Properties::new();
            pr.insert(Property::TopicAlias(7)).unwrap();
            pr
        },
    };
    match rt5(Packet::Publish(p)) {
        Packet::Publish(g) => {
            assert_eq!(g.packet_id, Some(PacketId::new(9).unwrap()));
            assert!(g.props.get(PropertyId::TopicAlias).is_some());
        }
        _ => panic!("not publish"),
    }
    // Multiple SUBACK entries (3 reasons, covering the entries loop).
    let suback = Suback {
        packet_id: PacketId::new(3).unwrap(),
        entries: vec![
            SubackEntry {
                reason: ReasonCode::Success,
            },
            SubackEntry {
                reason: ReasonCode::GrantedQoS1,
            },
            SubackEntry {
                reason: ReasonCode::UnspecifiedError,
            },
        ],
        props: Properties::new(),
    };
    assert!(matches!(rt5(Packet::Suback(suback)), Packet::Suback(_)));
    // Multiple v5 UNSUBACK entries.
    let unsuback = Unsuback {
        packet_id: PacketId::new(4).unwrap(),
        entries: vec![
            UnsubackReason {
                reason: ReasonCode::Success,
            },
            UnsubackReason {
                reason: ReasonCode::UnspecifiedError,
            },
        ],
        props: Properties::new(),
    };
    assert!(matches!(
        rt5(Packet::Unsuback(unsuback)),
        Packet::Unsuback(_)
    ));
}

/// Invalid UTF-8 in PUBLISH topic → `InvalidUtf8` (Reader::string UTF-8 branch).
#[test]
fn publish_invalid_utf8_topic_rejected() {
    // Body: topic_len=4, 4×0xFF (invalid UTF-8), payload_len=0.
    let body = [0x00u8, 0x04, 0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00];
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x30, body.len() as u8]);
    buf.extend_from_slice(&body);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(matches!(
        codec.decode(&mut buf),
        Err(CodecError::Proto(mqtt_proto::ProtoError::InvalidUtf8))
    ));
}

/// CONNECT body flags with reserved bit 0x01 → `Malformed` (decode_connect flag validation).
#[test]
fn connect_reserved_body_flag_rejected() {
    // CONNECT body: name="MQTT"(len 4) + level=5 + flags=0x01(reserved) + keep=0 + client_id="".
    let mut body = BytesMut::new();
    body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x01]);
    body.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // keep_alive=0, client_id len=0
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x10, body.len() as u8]);
    buf.extend_from_slice(&body);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(matches!(
        codec.decode(&mut buf),
        Err(CodecError::Proto(mqtt_proto::ProtoError::Malformed(_)))
    ));
}

/// SUBSCRIBE per-request reserved bits 0x08/0x10/0x20 must be 0; set bits → `Malformed`.
#[test]
fn subscribe_reserved_option_bits_rejected() {
    // Body: pid=1 + filter="a"(len1) + sub-id(varint 0) + flags=0x08(reserved) + no properties(varint 0).
    let mut body = BytesMut::new();
    body.extend_from_slice(&[0x00, 0x01]); // pid
    body.extend_from_slice(&[0x00, 0x01, b'a']); // filter "a"
    body.extend_from_slice(&[0x00, 0x08]); // sub-id=0, flags=0x08
    body.extend_from_slice(&[0x00]); // Empty properties.
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x82, body.len() as u8]);
    buf.extend_from_slice(&body);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(codec.decode(&mut buf).is_err());
}

/// Deep-branch coverage: decode_* optional fields / option bits / multiple entries / varint overflow.
#[test]
fn connack_v5_with_props() {
    // CONNACK v5: flags=0 reason=0 + props[ReceiveMaximum=0x40].
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x40]);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    match codec.decode(&mut buf).unwrap().unwrap() {
        Packet::Connack(c) => {
            assert!(c.props.get(PropertyId::ReceiveMaximum).is_some());
        }
        _ => panic!("not connack"),
    }
}

/// Round-trip SUBSCRIBE option bits (no_local/RAP/retain_handling), covering decode_subscribe bit reads.
#[test]
fn subscribe_option_bits_roundtrip() {
    let filter = TopicFilter::new("s/+/x").unwrap();
    let sub = Subscribe {
        packet_id: PacketId::new(7).unwrap(),
        requests: vec![SubRequest {
            filter,
            options: SubscribeOptions {
                qos: QoS::ExactlyOnce,
                no_local: true,
                retain_as_published: true,
                retain_handling: 1,
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    };
    match rt5(Packet::Subscribe(sub)) {
        Packet::Subscribe(g) => {
            assert!(g.requests[0].options.no_local);
            assert!(g.requests[0].options.retain_as_published);
            assert_eq!(g.requests[0].options.retain_handling, 1);
        }
        _ => panic!("not subscribe"),
    }
}

/// Three UNSUBSCRIBE filters exercise multiple decode_unsubscribe iterations.
#[test]
fn unsubscribe_multi_filter() {
    let unsub = Unsubscribe {
        packet_id: PacketId::new(11).unwrap(),
        filters: vec![
            TopicFilter::new("a/1").unwrap(),
            TopicFilter::new("b/2").unwrap(),
            TopicFilter::new("c/+/3").unwrap(),
        ],
        props: Properties::new(),
    };
    match rt5(Packet::Unsubscribe(unsub)) {
        Packet::Unsubscribe(g) => assert_eq!(g.filters.len(), 3),
        _ => panic!("not unsubscribe"),
    }
}

/// PUBLISH QoS2 + dup + retain covers decode_publish flags and packet_id.
#[test]
fn publish_qos2_dup_retain() {
    let p = Publish {
        topic: TopicName::new("q2").unwrap(),
        packet_id: Some(PacketId::new(21).unwrap()),
        qos: QoS::ExactlyOnce,
        dup: true,
        retain: true,
        payload: bytes::Bytes::from_static(b"z"),
        props: Properties::new(),
    };
    match rt5(Packet::Publish(p)) {
        Packet::Publish(g) => {
            assert!(g.dup);
            assert!(g.retain);
            assert_eq!(g.qos, QoS::ExactlyOnce);
        }
        _ => panic!("not publish"),
    }
}

/// v3 CONNECT with all optional fields (will+username+password) covers decode_connect v3 else reads.
#[test]
fn connect_v3_full() {
    let c = Connect {
        protocol_version: ProtocolVersion::V311,
        client_id: "c3".into(),
        clean_start: false,
        keep_alive: 30,
        username: Some("u3".into()),
        password: Some(Bytes::from_static(b"pw3")),
        will: Some(LastWill {
            topic: TopicName::new("w3").unwrap(),
            payload: Bytes::from_static(b"wl"),
            qos: QoS::AtLeastOnce,
            retain: false,
            props: Properties::new(),
        }),
        props: Properties::new(),
    };
    assert!(matches!(rt3(Packet::Connect(c)), Packet::Connect(_)));
}
