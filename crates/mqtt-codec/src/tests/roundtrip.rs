use super::*;

fn roundtrip(packet: Packet, version: ProtocolVersion) -> Packet {
    let mut buf = BytesMut::new();
    encode_packet(&packet, version, &mut buf).expect("encode");
    let mut codec = MqttCodec::with_default_limit(version);
    codec.decode(&mut buf).expect("decode").expect("frame")
}

#[test]
fn connect_roundtrip_v3() {
    let c = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V311,
        client_id: "cli-1".into(),
        clean_start: true,
        keep_alive: 60,
        username: Some("u".into()),
        password: Some(Bytes::from_static(b"p")),
        will: None,
        props: Properties::new(),
    });
    match roundtrip(c, ProtocolVersion::V311) {
        Packet::Connect(got) => {
            assert_eq!(got.client_id, "cli-1");
            assert_eq!(got.keep_alive, 60);
            assert_eq!(got.username.as_deref(), Some("u"));
            assert_eq!(got.password.as_deref(), Some(b"p".as_ref()));
        }
        _ => panic!("wrong variant"),
    }
}

/// MQTT 3.1: `MQIsdp`, level 3; shared v3 body (no properties) with 3.1.1/5.0; V31 survives round-trip.
#[test]
fn connect_roundtrip_v31() {
    let c = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V31,
        client_id: "cli-31".into(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    });
    match roundtrip(c, ProtocolVersion::V31) {
        Packet::Connect(got) => {
            assert_eq!(got.protocol_version, ProtocolVersion::V31);
            assert_eq!(got.client_id, "cli-31");
            assert!(got.clean_start);
            assert_eq!(got.keep_alive, 60);
        }
        _ => panic!("wrong variant"),
    }
}

/// 3.1 CONNECT carries `MQIsdp` and level 3 in its variable header; `probe_connect_version` detects V31.
#[test]
fn v31_connect_wire_probe() {
    let c = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V31,
        client_id: "cli-31".into(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    });
    let mut buf = BytesMut::new();
    encode_packet(&c, ProtocolVersion::V31, &mut buf).unwrap();
    assert_eq!(
        probe_connect_version(&buf.freeze()),
        Some(ProtocolVersion::V31)
    );
}

#[test]
fn connect_with_will_roundtrip_v5() {
    let mut props = Properties::new();
    props
        .insert(Property::UserProp(UserProperty::new("k", "v").unwrap()))
        .ok();
    let c = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "v5".into(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: Some(LastWill {
            topic: TopicName::new("w/t").unwrap(),
            payload: Bytes::from_static(b"bye"),
            qos: QoS::ExactlyOnce,
            retain: true,
            props: Properties::new(),
        }),
        props,
    });
    match roundtrip(c, ProtocolVersion::V5) {
        Packet::Connect(got) => {
            assert_eq!(got.client_id, "v5");
            let w = got.will.expect("will");
            assert_eq!(w.qos, QoS::ExactlyOnce);
            assert!(w.retain);
            assert_eq!(w.payload.as_ref(), b"bye");
        }
        _ => panic!("wrong variant"),
    }
}

#[test]
fn publish_roundtrip_all_qos() {
    for (qos, pid) in [
        (QoS::AtMostOnce, None),
        (QoS::AtLeastOnce, Some(PacketId(1))),
        (QoS::ExactlyOnce, Some(PacketId(65535))),
    ] {
        let p = Packet::Publish(Publish {
            topic: TopicName::new("a/b/c").unwrap(),
            packet_id: pid,
            qos,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"hello"),
            props: Properties::new(),
        });
        match roundtrip(p, ProtocolVersion::V311) {
            Packet::Publish(got) => {
                assert_eq!(got.qos, qos);
                assert_eq!(got.payload.as_ref(), b"hello");
                assert!(got.retain);
            }
            _ => panic!("wrong variant"),
        }
    }
}

#[test]
fn ack_and_subscribe_roundtrip() {
    let pubrel = Packet::Pubrel(Pubrel {
        packet_id: PacketId(9),
        reason: ReasonCode::Success,
        props: Properties::new(),
    });
    assert!(matches!(
        roundtrip(pubrel, ProtocolVersion::V311),
        Packet::Pubrel(_)
    ));

    // v3.1.1 SUBSCRIBE options contain only QoS (bits2-7 reserved). v5 bits are invalid in 3.1.1;
    // the encoder masks them, so v5 fields round-trip as zero.
    let sub_v3 = Packet::Subscribe(Subscribe {
        packet_id: PacketId(2),
        requests: vec![SubRequest {
            filter: TopicFilter::new("a/+").unwrap(),
            options: SubscribeOptions {
                qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    });
    match roundtrip(sub_v3, ProtocolVersion::V311) {
        Packet::Subscribe(got) => {
            assert_eq!(got.requests[0].options.qos, QoS::AtLeastOnce);
            assert!(!got.requests[0].options.no_local);
            assert_eq!(got.requests[0].options.retain_handling, 0);
        }
        _ => panic!("wrong variant"),
    }

    // v5 SUBSCRIBE: valid no_local / retain_handling options survive round-trip.
    let sub_v5 = Packet::Subscribe(Subscribe {
        packet_id: PacketId(2),
        requests: vec![SubRequest {
            filter: TopicFilter::new("a/+").unwrap(),
            options: SubscribeOptions {
                qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 1,
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    });
    match roundtrip(sub_v5, ProtocolVersion::V5) {
        Packet::Subscribe(got) => {
            assert!(got.requests[0].options.no_local);
            assert_eq!(got.requests[0].options.retain_handling, 1);
        }
        _ => panic!("wrong variant"),
    }
}

/// Version fidelity: v3.1.1 SUBACK allows only {0,1,2,0x80}; reject v5 failure code 0x87
/// NotAuthorized in v3.1.1, accept in v5. Layouts differ: v3 has no properties; v5 has an empty property varint.
#[test]
fn v3_suback_rejects_v5_failure_code() {
    // v3.1.1 SUBACK(0x90), Remaining Length 3: pid(0x0001) + reason(0x87).
    let v3_frame = [0x90u8, 0x03, 0x00, 0x01, 0x87];
    let mut buf = BytesMut::from(&v3_frame[..]);
    let mut c3 = MqttCodec::with_default_limit(ProtocolVersion::V311);
    assert!(
        matches!(c3.decode(&mut buf), Err(CodecError::Proto(_))),
        "v3.1.1 SUBACK 0x87 must be rejected"
    );
    // v5 SUBACK(0x90), Remaining Length 4: pid(0x0001) + empty properties(0x00) + reason(0x87).
    let v5_frame = [0x90u8, 0x04, 0x00, 0x01, 0x00, 0x87];
    let mut buf = BytesMut::from(&v5_frame[..]);
    let mut c5 = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(
        matches!(c5.decode(&mut buf), Ok(Some(Packet::Suback(_)))),
        "v5 SUBACK 0x87 (NotAuthorized) must decode"
    );
}

/// Version fidelity: reject reserved SUBSCRIBE bits2-7 in v3.1.1 (bit2 no_local is invalid);
/// accept bit2 = No Local in v5.
#[test]
fn v3_subscribe_rejects_reserved_option_bits() {
    // v3.1.1 SUBSCRIBE(0x82), Remaining Length 6: pid + filter("a") + options(0x04=no_local).
    let v3_frame = [0x82u8, 0x06, 0x00, 0x01, 0x00, 0x01, 0x61, 0x04];
    let mut buf = BytesMut::from(&v3_frame[..]);
    let mut c3 = MqttCodec::with_default_limit(ProtocolVersion::V311);
    assert!(
        matches!(c3.decode(&mut buf), Err(CodecError::Proto(_))),
        "v3.1.1 SUBSCRIBE with no_local bit must be rejected"
    );
    // v5 SUBSCRIBE(0x82), Remaining Length 7: pid + empty properties(0x00) + filter("a") + options(0x04).
    let v5_frame = [0x82u8, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 0x61, 0x04];
    let mut buf = BytesMut::from(&v5_frame[..]);
    let mut c5 = MqttCodec::with_default_limit(ProtocolVersion::V5);
    match c5.decode(&mut buf).expect("decode v5").expect("frame") {
        Packet::Subscribe(s) => assert!(
            s.requests[0].options.no_local,
            "v5 SUBSCRIBE no_local bit must decode"
        ),
        other => panic!("expected SUBSCRIBE, got {other:?}"),
    }
}

/// Reject any reserved CONNACK flag bits1-7 in v3/v5;
/// only session-present(bit0) is valid.
#[test]
fn connack_rejects_reserved_flags() {
    // v3 CONNACK: [0x20, 0x02, ack_flags, return_code]
    let bad = [0x20u8, 0x02, 0x02, 0x00]; // Reserved bit1 set.
    let mut buf = BytesMut::from(&bad[..]);
    let mut c3 = MqttCodec::with_default_limit(ProtocolVersion::V311);
    assert!(
        matches!(c3.decode(&mut buf), Err(CodecError::Proto(_))),
        "CONNACK with reserved bit1 set must be rejected"
    );
    let good = [0x20u8, 0x02, 0x01, 0x00]; // Session-present only.
    let mut buf = BytesMut::from(&good[..]);
    let mut c3 = MqttCodec::with_default_limit(ProtocolVersion::V311);
    assert!(
        matches!(c3.decode(&mut buf), Ok(Some(Packet::Connack(_)))),
        "CONNACK with only session-present must decode"
    );
}

/// Version fidelity: AUTH (type 0xF) is MQTT 5.0 only; reject in v3.1.1, accept in v5.
#[test]
fn auth_packet_v5_only() {
    // Minimal AUTH: [0xF0, 0x00] (Remaining Length 0; v5 defaults: Success, no properties/data).
    let frame = [0xF0u8, 0x00];
    let mut buf = BytesMut::from(&frame[..]);
    let mut c3 = MqttCodec::with_default_limit(ProtocolVersion::V311);
    assert!(
        matches!(c3.decode(&mut buf), Err(CodecError::Proto(_))),
        "v3.1.1 解码 AUTH 必须拒绝（AUTH 为 5.0 专属）"
    );
    let mut buf = BytesMut::from(&frame[..]);
    let mut c5 = MqttCodec::with_default_limit(ProtocolVersion::V5);
    assert!(
        matches!(c5.decode(&mut buf), Ok(Some(Packet::Auth(_)))),
        "v5 解码 AUTH 必须通过"
    );
}

/// v5 Enhanced Auth: round-trip binary Auth Data in AUTH.
#[test]
fn auth_roundtrip_with_data_v5() {
    let mut props = Properties::new();
    props
        .insert(Property::UserProp(
            UserProperty::new("auth-method", "scram").unwrap(),
        ))
        .ok();
    let data = Bytes::from_static(b"\x01\x02scram-challenge");
    let a = Packet::Auth(Auth {
        reason: ReasonCode::ContinueAuthentication,
        props,
        data: data.clone(),
    });
    match roundtrip(a, ProtocolVersion::V5) {
        Packet::Auth(got) => {
            assert_eq!(got.reason, ReasonCode::ContinueAuthentication);
            assert_eq!(got.data, data);
        }
        _ => panic!("wrong variant"),
    }
}

/// Reject disallowed SessionExpiryInterval in PUBLISH (PropertyNotAllowed).
#[test]
fn disallowed_property_on_publish_rejected() {
    let mut props = Properties::new();
    props.insert(Property::SessionExpiryInterval(3600)).ok();
    let p = Packet::Publish(Publish {
        packet_id: None,
        dup: false,
        topic: TopicName::new("t").unwrap(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        props,
    });
    let mut buf = BytesMut::new();
    encode_packet(&p, ProtocolVersion::V5, &mut buf).expect("encode");
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    let res = codec.decode(&mut buf);
    assert!(
        matches!(
            res,
            Err(CodecError::Proto(
                mqtt_proto::error::ProtoError::PropertyNotAllowed(
                    mqtt_proto::properties::PropertyId::SessionExpiryInterval
                )
            ))
        ),
        "expected PropertyNotAllowed, got {res:?}"
    );
}

/// Reject wildcard characters in Response Topic properties (MQTT-3.3.2-14).
#[test]
fn response_topic_wildcards_rejected_on_decode() {
    for value in ["bad/#", "bad/+"] {
        let mut props = Properties::new();
        props.insert(Property::ResponseTopic(value.into())).unwrap();
        let p = Packet::Publish(Publish {
            packet_id: None,
            dup: false,
            topic: TopicName::new("t").unwrap(),
            payload: Bytes::from_static(b"x"),
            qos: QoS::AtMostOnce,
            retain: false,
            props,
        });
        let mut buf = BytesMut::new();
        encode_packet(&p, ProtocolVersion::V5, &mut buf).expect("encode");
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
        let res = codec.decode(&mut buf);
        assert!(
            matches!(
                res,
                Err(CodecError::Proto(
                    mqtt_proto::error::ProtoError::MalformedProperty(
                        mqtt_proto::properties::PropertyId::ResponseTopic
                    )
                ))
            ),
            "expected MalformedProperty(ResponseTopic) for {value:?}, got {res:?}"
        );
    }
}

/// Reject Payload Format Indicator > 1 on decode.
#[test]
fn payload_format_indicator_gt_1_rejected() {
    // Handcrafted v5 PUBLISH: header 0x30 + Remaining Length + topic "t" + properties(PFI=2).
    // Body = topic(0x00 0x01 't') + properties(length 0x02 + 0x01 0x02) = 6 bytes.
    let mut frame = BytesMut::from(&[0x30u8, 0x06, 0x00, 0x01, b't', 0x02, 0x01, 0x02][..]);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    let res = codec.decode(&mut frame);
    assert!(
        matches!(
            res,
            Err(CodecError::Proto(mqtt_proto::error::ProtoError::Malformed(
                _
            )))
        ),
        "expected Malformed for PFI>1, got {res:?}"
    );
}

#[test]
fn malformed_remaining_length_no_panic() {
    // 5 continuation bytes: malformed variable integer, error without panic.
    let mut buf = BytesMut::from(&[0x30u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01][..]);
    let codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
    let mut codec = codec;
    let _ = codec.decode(&mut buf); // Must not panic.
}

#[test]
fn invalid_flags_rejected() {
    // SUBSCRIBE flags must be 0010; 0000 yields InvalidFlags.
    // SUBSCRIBE=8, Remaining Length=2 (packet id 0001) + 1 filter... header alone triggers validation.
    let mut buf = BytesMut::from(&[0x80u8, 0x02, 0x00, 0x01, 0x00, 0x02, 0x61, 0x62, 0x00][..]);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
    match codec.decode(&mut buf) {
        Err(CodecError::InvalidFlags { .. }) => {}
        other => panic!("expected InvalidFlags, got {other:?}"),
    }
}

#[test]
fn packet_too_large_rejected() {
    // Claimed Remaining Length exceeds 1 MiB.
    let mut buf = BytesMut::new();
    buf.put_u8(0x30);
    // Encoded Remaining Length = 2_000_000 > DEFAULT_MAX_PACKET_SIZE.
    let mut v = 2_000_000u32;
    loop {
        let byte = (v % 128) as u8;
        v /= 128;
        if v > 0 {
            buf.put_u8(byte | 0x80);
        } else {
            buf.put_u8(byte);
            break;
        }
    }
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
    match codec.decode(&mut buf) {
        Err(CodecError::PacketTooLarge { .. }) => {}
        other => panic!("expected PacketTooLarge, got {other:?}"),
    }
}

/// Fidelity: reject QoS>0 PUBLISH without Packet Id as malformed,
/// instead of silently emitting invalid wire frames.
#[test]
fn publish_qos_gt0_without_packet_id_rejected() {
    for v in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let p = Publish {
            topic: TopicName::new("t").unwrap(),
            packet_id: None,
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"x"),
            props: Properties::new(),
        };
        let mut buf = BytesMut::new();
        let r = encode_packet(&Packet::Publish(p), v, &mut buf);
        assert!(
            matches!(
                r,
                Err(CodecError::Proto(mqtt_proto::error::ProtoError::Malformed(
                    _
                )))
            ),
            "QoS>0 PUBLISH without packet id must be rejected (v={v:?}), got {r:?}"
        );
    }
}

/// Control: allow QoS0 PUBLISH with Packet Id (ignored and omitted from encoding).
#[test]
fn publish_qos0_with_packet_id_still_encodes() {
    let p = Publish {
        topic: TopicName::new("t").unwrap(),
        packet_id: Some(PacketId::new(9).unwrap()),
        qos: QoS::AtMostOnce,
        dup: false,
        retain: false,
        payload: Bytes::from_static(b"x"),
        props: Properties::new(),
    };
    let mut buf = BytesMut::new();
    assert!(
        encode_packet(&Packet::Publish(p), ProtocolVersion::V311, &mut buf).is_ok(),
        "QoS0 PUBLISH with an id must still encode (id ignored)"
    );
}

/// `CodecError` maps to v5 DISCONNECT/CONNACK Reason Codes for upper-layer closure.
/// Structural failures are MalformedPacket; protocol-semantic violations are ProtocolError;
/// invalid Topic Alias values map to TopicAliasInvalid.
#[test]
fn codec_error_maps_to_v5_reason() {
    use mqtt_proto::error::{MalformedErrorDetail, ProtoError, ProtocolErrorDetail};
    use mqtt_proto::properties::PropertyId;
    use mqtt_proto::reason::ReasonCode;
    assert_eq!(
        CodecError::MalformedRemainingLength.v5_reason(),
        ReasonCode::MalformedPacket
    );
    assert_eq!(
        CodecError::InvalidFlags {
            flags: 0,
            kind: mqtt_proto::PacketKind::Publish
        }
        .v5_reason(),
        ReasonCode::MalformedPacket
    );
    assert_eq!(
        CodecError::Truncated.v5_reason(),
        ReasonCode::MalformedPacket
    );
    assert_eq!(
        CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::UnknownPacketType,
        ))
        .v5_reason(),
        ReasonCode::MalformedPacket
    );
    assert_eq!(
        CodecError::PacketTooLarge { size: 11, max: 10 }.v5_reason(),
        ReasonCode::PacketTooLarge
    );
    assert_eq!(
        CodecError::Io(std::io::Error::other("io")).v5_reason(),
        ReasonCode::UnspecifiedError
    );
    for (error, expected) in [
        (ProtoError::ZeroPacketId, ReasonCode::ProtocolError),
        (
            ProtoError::PropertyNotAllowed(PropertyId::SessionExpiryInterval),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::DuplicateProperty(PropertyId::TopicAlias),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::MalformedProperty(PropertyId::ReceiveMaximum),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::MalformedProperty(PropertyId::TopicAlias),
            ReasonCode::TopicAliasInvalid,
        ),
        (
            ProtoError::Malformed(MalformedErrorDetail::PayloadFormatIndicatorOutOfRange),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::Malformed(MalformedErrorDetail::InvalidSubscriptionOptions),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::ReasonNotAllowed {
                code: 0x01,
                kind: "PUBACK",
            },
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::ProtocolError(ProtocolErrorDetail::TopicLayerLimitExceeded),
            ReasonCode::ProtocolError,
        ),
        (
            ProtoError::Malformed(MalformedErrorDetail::SubscribeReservedBits),
            ReasonCode::MalformedPacket,
        ),
    ] {
        assert_eq!(CodecError::Proto(error).v5_reason(), expected);
    }
}

/// Equivalent constructors: `MqttCodec::new` (explicit limit) and `with_default_limit` (1 MiB).
#[test]
fn codec_ctor_new_and_default_limit() {
    let mut a = MqttCodec::new(ProtocolVersion::V5, 4096);
    let mut b = MqttCodec::with_default_limit(ProtocolVersion::V5);
    // new(small limit) should reject oversized frames; with_default_limit allows the same size.
    let frame = [0u8; 8]; // Small frame.
    let _ = a.decode(&mut BytesMut::from(&frame[..])); // Must not panic.
    let _ = b.decode(&mut BytesMut::from(&frame[..]));
}

/// Exercise lib.rs APIs: `version()` / tokio-util `Encoder` and `Decoder` / `frame_len`
/// / `decode_bytes`, completing line coverage and checking facade behavior.
#[test]
fn lib_public_api_smoke() {
    let mut codec = MqttCodec::new(ProtocolVersion::V5, 1024);
    assert_eq!(codec.version(), ProtocolVersion::V5);

    // Encode via tokio-util Encoder, rather than encode_packet: PINGREQ = [0xC0, 0x00].
    let mut out = BytesMut::new();
    codec
        .encode(Packet::Pingreq, &mut out)
        .expect("encode via Encoder trait");
    assert_eq!(out.as_ref(), &[0xC0u8, 0x00]);

    // frame_len: complete PINGREQ → Some(2); partial/empty → None.
    assert_eq!(frame_len(&[0xC0u8, 0x00]), Some(2));
    assert_eq!(frame_len(&[0xC0u8][..]), None);
    assert_eq!(frame_len(&[] as &[u8]), None);

    // decode_bytes: decode one frame from Bytes and trim consumed bytes.
    let mut bytes = Bytes::from_static(&[0xC0u8, 0x00]);
    let decoded = decode_bytes(&mut bytes, ProtocolVersion::V5).expect("decode_bytes");
    assert!(matches!(decoded, Some(Packet::Pingreq)));
    assert!(bytes.is_empty(), "已消费字节须被裁剪");
}
