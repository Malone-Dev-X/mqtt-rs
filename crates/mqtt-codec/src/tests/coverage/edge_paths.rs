use super::*;

/// PUBLISH property varint 4×0x80 → MalformedRemainingLength (u32_varint overflow loop).
#[test]
fn props_varint_overflow_malformed() {
    // PUBLISH body: topic("a") + props_varint=0x80,0x80,0x80,0x80 (4×0x80 overflows).
    let mut body = Vec::new();
    body.extend_from_slice(&[0x00, 0x01, b'a']); // topic "a"
    body.extend_from_slice(&[0x80, 0x80, 0x80, 0x80]);
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x30, body.len() as u8]);
    buf.extend_from_slice(&body);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(codec.decode(&mut buf).is_err());
}

/// Deep branches: take_varint overflow / all connack_v3 codes / subscribe reserved bits /
/// DISCONNECT+AUTH props+data / ack into_X / reader u32_varint overflow.
#[test]
fn deep_branches_battery() {
    // 1. SubId(0x0B) value varint 4×0x80 → take_varint overflow (decode.rs 367-373).
    assert!(properties_from_bytes(&[0x05, 0x0B, 0x80, 0x80, 0x80, 0x80]).is_err());

    // 2. All 6 CONNACK v3 codes (484-489) + invalid code (490).
    for code in [0u8, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x20, 0x02, 0x00, code]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
        assert!(codec.decode(&mut buf).is_ok(), "v3 connack code {code}");
    }
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x20, 0x02, 0x00, 0x06]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
        assert!(codec.decode(&mut buf).is_err(), "v3 connack bad code");
    }

    // 3. SUBSCRIBE reserved bit 0x40 (591-593).
    {
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0x00, 0x01]); // pid
        body.extend_from_slice(&[0x00]); // v5 props empty
        body.extend_from_slice(&[0x00, 0x01, b'a']); // filter "a"
        body.extend_from_slice(&[0x40]); // opts=0x40 (reserved).
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x82, body.len() as u8]);
        buf.extend_from_slice(&body);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }

    // 4. DISCONNECT v5 with props (reason + ReasonString) (686-693).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xE0, 0x06, 0x00, 0x04, 0x1F, 0x00, 0x01, 0x78]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_ok());
    }

    // 5. AUTH carries data in Authentication Data, without a payload.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xF0, 0x07, 0x18, 0x05, 0x16, 0x00, 0x02, 0xAA, 0xBB]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        match codec.decode(&mut buf).unwrap().unwrap() {
            Packet::Auth(a) => {
                assert_eq!(a.reason, ReasonCode::ContinueAuthentication);
                assert_eq!(a.data, bytes::Bytes::from_static(b"\xaa\xbb"));
            }
            _ => panic!("not auth"),
        }
    }

    // 6. Round-trip ack types with props (into_pubrec/pubrel/pubcomp).
    let pubrec = Pubrec {
        packet_id: PacketId::new(21).unwrap(),
        reason: ReasonCode::Success,
        props: {
            let mut pr = Properties::new();
            pr.insert(Property::UserProp(UserProperty {
                key: "k".into(),
                value: "v".into(),
            }))
            .unwrap();
            pr
        },
    };
    assert!(matches!(rt5(Packet::Pubrec(pubrec)), Packet::Pubrec(_)));
    let pubrel = Pubrel {
        packet_id: PacketId::new(22).unwrap(),
        reason: ReasonCode::Success,
        props: Properties::new(),
    };
    assert!(matches!(rt5(Packet::Pubrel(pubrel)), Packet::Pubrel(_)));
    let pubcomp = Pubcomp {
        packet_id: PacketId::new(23).unwrap(),
        reason: ReasonCode::Success,
        props: Properties::new(),
    };
    assert!(matches!(rt5(Packet::Pubcomp(pubcomp)), Packet::Pubcomp(_)));

    // 7. reader u32_varint overflow: SUBSCRIBE property varint 4×0x80 (line 213).
    {
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0x00, 0x01]); // pid
        body.extend_from_slice(&[0x80, 0x80, 0x80, 0x80]); // Property varint overflow.
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x82, body.len() as u8]);
        buf.extend_from_slice(&body);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
}

/// probe_connect_version early returns + decode_frame partial / PUBLISH QoS=3 / unknown type.
#[test]
fn probe_and_frame_edges() {
    // probe: src<2 → None (line 28).
    assert_eq!(probe_connect_version(&[0x10]), None);
    // probe: non-CONNECT (PUBLISH 0x30) → None (line 33).
    assert_eq!(probe_connect_version(&[0x30, 0x00]), None);
    // probe: pos>=len after varint 0x80 → None (line 39).
    assert_eq!(probe_connect_version(&[0x10, 0x80]), None);
    // probe: pos+2>len → None (line 49).
    assert_eq!(probe_connect_version(&[0x10, 0x01, 0x00]), None);
    // probe: complete CONNECT → Some(V311) (normal path + break at line 44).
    let probe_bytes: Vec<u8> = vec![0x10, 0x07, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    assert_eq!(
        probe_connect_version(&probe_bytes),
        Some(ProtocolVersion::V311)
    );

    // decode_frame: partial (remaining=5, only 3 body bytes) → Ok(None) (lines 115-116).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x30, 0x05, 0x00, 0x01, 0x02]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_ok()); // Partial frame → Ok(None).
    }
    // decode_frame: PUBLISH QoS=3 → malformed (line 140). first=0x36(type3|flags0x06).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x36, 0x01, 0x00]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // decode_frame: unknown type 0x00 → Malformed (line 73).
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x00, 0x00]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
    // decode_frame: remaining > MAX_REMAINING_LENGTH (line 102); four 0x7F bytes give the valid maximum;
    // use 0x81 0x00 0x00 0x00 (=268435456+... actually 0x81→268435456*... exceeds MAX=268435455).
    {
        let mut buf = BytesMut::new();
        // Remaining Length varint 0xFF,0xFF,0xFF,0x7F = 268435455 (valid MAX); use 0x80,0xFF,0xFF,0x7F to exceed.
        buf.extend_from_slice(&[0x30, 0x80, 0xFF, 0xFF, 0x7F]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        assert!(codec.decode(&mut buf).is_err());
    }
}

/// Invalid UTF-8 string properties cover each string arm's take_string `InvalidUtf8`.
#[test]
fn string_props_invalid_utf8_rejected() {
    // 7 string property IDs: ContentType 0x03 / ResponseTopic 0x08 / AssignedClient 0x12 /
    // AuthMethod 0x15 / ResponseInfo 0x1A / ServerRef 0x1C / ReasonStr 0x1F.
    for id in [0x03, 0x08, 0x12, 0x15, 0x1A, 0x1C, 0x1F] {
        // Blob: varint len=4 + [id, u16len=1, 0xFF(invalid UTF-8)].
        let blob = [0x04, id, 0x00, 0x01, 0xFF];
        assert!(
            properties_from_bytes(&blob).is_err(),
            "string prop 0x{id:02X}"
        );
    }
}

/// Truncated binary properties → take_binary Truncated.
#[test]
fn binary_props_truncated_rejected() {
    // CorrelationData 0x09 / AuthData 0x16: u16 len=4, only 2 value bytes.
    for id in [0x09, 0x16] {
        let blob = [0x05, id, 0x00, 0x04, 0x00, 0x01];
        assert!(
            properties_from_bytes(&blob).is_err(),
            "binary prop 0x{id:02X}"
        );
    }
}

/// Minimal v5 DISCONNECT/AUTH/PUBACK else branches (default reason / empty props / empty data).
#[test]
fn v5_minimal_else_branches() {
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    // Empty DISCONNECT body → else{ Success, new }.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xE0, 0x00]);
        assert!(codec.decode(&mut buf).is_ok());
    }
    // Empty AUTH body → reason=Success / empty props / empty data.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0xF0, 0x00]);
        assert!(codec.decode(&mut buf).is_ok());
    }
    // Minimal v5 PUBACK (pid only) → default reason + empty props.
    {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x40, 0x02, 0x00, 0x01]);
        assert!(codec.decode(&mut buf).is_ok());
    }
}

/// Truncated u8/u16/u32 property values cover take_* Truncated in each type arm.
#[test]
fn property_value_truncation_per_type() {
    // u8 property: PFI 0x01 missing value.
    assert!(properties_from_bytes(&[0x01, 0x01]).is_err());
    // u16 property: TopicAlias 0x23 with only 1 value byte.
    assert!(properties_from_bytes(&[0x02, 0x23, 0x00]).is_err());
    // u32 property: MsgExpiry 0x02 with only 2 value bytes.
    assert!(properties_from_bytes(&[0x03, 0x02, 0x00, 0x01]).is_err());
}

/// take_varint / take_binary / take_string Truncated paths (values shorter than their types).
#[test]
fn take_helpers_truncated_per_type() {
    // take_varint: SubId(0x0B) missing value.
    assert!(properties_from_bytes(&[0x01, 0x0B]).is_err());
    // take_binary: CorrelationData(0x09) u16len=2, only 1 value byte.
    assert!(properties_from_bytes(&[0x04, 0x09, 0x00, 0x02, 0x00]).is_err());
    // take_string: ContentType(0x03) u16len=2, only 1 value byte.
    assert!(properties_from_bytes(&[0x04, 0x03, 0x00, 0x02, 0x41]).is_err());
    // take_binary with zero length (valid empty value) → Ok.
    assert!(properties_from_bytes(&[0x03, 0x09, 0x00, 0x00, 0x00]).is_ok());
}

/// Maximal successful frames cover decode_* field reads and final `return Ok` lines.
#[test]
fn all_packets_maximal_success() {
    // CONNECT v5 with all fields and rich properties (allowed: SessionExpiry / UserProperty).
    let mut cp = Properties::new();
    cp.insert(Property::SessionExpiryInterval(100)).unwrap();
    cp.insert(Property::UserProp(UserProperty {
        key: "a".into(),
        value: "b".into(),
    }))
    .unwrap();
    let mut wp = Properties::new();
    wp.insert(Property::WillDelayInterval(1)).unwrap();
    let conn = Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "max".into(),
        clean_start: true,
        keep_alive: 30,
        username: Some("u".into()),
        password: Some(Bytes::from_static(b"pw")),
        will: Some(LastWill {
            topic: TopicName::new("w").unwrap(),
            payload: Bytes::from_static(b"wp"),
            qos: QoS::AtLeastOnce,
            retain: true,
            props: wp,
        }),
        props: cp,
    };
    assert!(matches!(rt5(Packet::Connect(conn)), Packet::Connect(_)));

    // PUBLISH v5 with all properties + alias + qos2 + dup + retain.
    let mut pp = Properties::new();
    pp.insert(Property::PayloadFormatIndicator(false)).unwrap();
    pp.insert(Property::MessageExpiryInterval(100)).unwrap();
    pp.insert(Property::ContentType("t/x".into())).unwrap();
    pp.insert(Property::ResponseTopic("resp".into())).unwrap();
    pp.insert(Property::CorrelationData(Bytes::from_static(b"corr")))
        .unwrap();
    pp.insert(Property::TopicAlias(5)).unwrap();
    let publ = Publish {
        topic: TopicName::new("t/1").unwrap(),
        packet_id: Some(PacketId::new(55).unwrap()),
        qos: QoS::ExactlyOnce,
        dup: true,
        retain: true,
        payload: Bytes::from_static(b"pl"),
        props: pp,
    };
    assert!(matches!(rt5(Packet::Publish(publ)), Packet::Publish(_)));

    // SUBSCRIBE with multiple requests + options + props.
    let mut sp = Properties::new();
    sp.insert(Property::UserProp(UserProperty {
        key: "u".into(),
        value: "v".into(),
    }))
    .unwrap();
    let sub = Subscribe {
        packet_id: PacketId::new(61).unwrap(),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("m/+/x").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: 2,
                    subscription_id: None,
                },
            },
            SubRequest {
                filter: TopicFilter::new("n/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            },
        ],
        props: sp,
    };
    assert!(matches!(rt5(Packet::Subscribe(sub)), Packet::Subscribe(_)));

    // SUBACK with multiple entries + props.
    let mut ap = Properties::new();
    ap.insert(Property::UserProp(UserProperty {
        key: "k".into(),
        value: "v".into(),
    }))
    .unwrap();
    let suback = Suback {
        packet_id: PacketId::new(62).unwrap(),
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
        props: ap,
    };
    assert!(matches!(rt5(Packet::Suback(suback)), Packet::Suback(_)));

    // UNSUBSCRIBE with multiple filters + props.
    let mut up = Properties::new();
    up.insert(Property::UserProp(UserProperty {
        key: "k".into(),
        value: "v".into(),
    }))
    .unwrap();
    let unsub = Unsubscribe {
        packet_id: PacketId::new(63).unwrap(),
        filters: vec![
            TopicFilter::new("a").unwrap(),
            TopicFilter::new("b/+/c").unwrap(),
            TopicFilter::new("d/#").unwrap(),
        ],
        props: up,
    };
    assert!(matches!(
        rt5(Packet::Unsubscribe(unsub)),
        Packet::Unsubscribe(_)
    ));

    // UNSUBACK with multiple entries + props.
    let mut up2 = Properties::new();
    up2.insert(Property::UserProp(UserProperty {
        key: "k".into(),
        value: "v".into(),
    }))
    .unwrap();
    let unsuback = Unsuback {
        packet_id: PacketId::new(64).unwrap(),
        entries: vec![
            UnsubackReason {
                reason: ReasonCode::Success,
            },
            UnsubackReason {
                reason: ReasonCode::UnspecifiedError,
            },
        ],
        props: up2,
    };
    assert!(matches!(
        rt5(Packet::Unsuback(unsuback)),
        Packet::Unsuback(_)
    ));
}
