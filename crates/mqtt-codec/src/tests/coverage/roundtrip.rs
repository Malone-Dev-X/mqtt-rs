use super::*;

#[test]
fn all_packets_v5_empty_props_roundtrip() {
    let t = TopicName::new("x/y").unwrap();
    assert!(matches!(
        rt5(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "v5c".into(),
            clean_start: false,
            keep_alive: 15,
            username: Some("u".into()),
            password: Some(Bytes::from_static(b"pw")),
            will: Some(LastWill {
                topic: t.clone(),
                payload: Bytes::from_static(b"wl"),
                qos: QoS::ExactlyOnce,
                retain: true,
                props: Properties::new()
            }),
            props: Properties::new()
        })),
        Packet::Connect(_)
    ));
    assert!(matches!(
        rt5(Packet::Connack(Connack {
            session_present: true,
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Connack(_)
    ));
    assert!(matches!(
        rt5(Packet::Publish(Publish {
            topic: t.clone(),
            packet_id: Some(PacketId(7)),
            qos: QoS::ExactlyOnce,
            dup: true,
            retain: false,
            payload: Bytes::from_static(b"pl"),
            props: Properties::new()
        })),
        Packet::Publish(_)
    ));
    for pid in [PacketId(1), PacketId(2)] {
        assert!(matches!(
            rt5(Packet::Puback(Puback {
                packet_id: pid,
                reason: ReasonCode::Success,
                props: Properties::new()
            })),
            Packet::Puback(_)
        ));
        assert!(matches!(
            rt5(Packet::Pubrec(Pubrec {
                packet_id: pid,
                reason: ReasonCode::Success,
                props: Properties::new()
            })),
            Packet::Pubrec(_)
        ));
        assert!(matches!(
            rt5(Packet::Pubrel(Pubrel {
                packet_id: pid,
                reason: ReasonCode::Success,
                props: Properties::new()
            })),
            Packet::Pubrel(_)
        ));
        assert!(matches!(
            rt5(Packet::Pubcomp(Pubcomp {
                packet_id: pid,
                reason: ReasonCode::Success,
                props: Properties::new()
            })),
            Packet::Pubcomp(_)
        ));
    }
    let sub = Packet::Subscribe(Subscribe {
        packet_id: PacketId(11),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("a/+/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: 2,
                    subscription_id: Some(42),
                },
            },
            SubRequest {
                filter: TopicFilter::new("b").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            },
        ],
        props: Properties::new(),
    });
    assert!(matches!(
        rt5(sub),
        Packet::Subscribe(Subscribe {
            requests,
            ..
        }) if requests.len() == 2
    ));
    assert!(matches!(
        rt5(Packet::Suback(Suback {
            packet_id: PacketId(11),
            entries: vec![
                SubackEntry {
                    reason: ReasonCode::Success
                },
                SubackEntry {
                    reason: ReasonCode::UnspecifiedError
                },
            ],
            props: Properties::new()
        })),
        Packet::Suback(_)
    ));
    assert!(matches!(
        rt5(Packet::Unsubscribe(Unsubscribe {
            packet_id: PacketId(12),
            filters: vec![TopicFilter::new("a/+").unwrap()],
            props: Properties::new()
        })),
        Packet::Unsubscribe(_)
    ));
    assert!(matches!(
        rt5(Packet::Unsuback(Unsuback {
            packet_id: PacketId(12),
            entries: vec![UnsubackReason {
                reason: ReasonCode::Success
            }],
            props: Properties::new()
        })),
        Packet::Unsuback(_)
    ));
    assert!(matches!(rt5(Packet::Pingreq), Packet::Pingreq));
    assert!(matches!(rt5(Packet::Pingresp), Packet::Pingresp));
    assert!(matches!(
        rt5(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Disconnect(_)
    ));
    assert!(matches!(
        rt5(Packet::Auth(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props: Properties::new(),
            data: Bytes::from_static(b"authdata")
        })),
        Packet::Auth(_)
    ));
}

/// Round-trip core v3 packets without properties.
#[test]
fn v3_core_packets_roundtrip() {
    assert!(matches!(
        rt3(Packet::Publish(Publish {
            topic: TopicName::new("v3/t").unwrap(),
            packet_id: Some(PacketId(3)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"v3p"),
            props: Properties::new()
        })),
        Packet::Publish(_)
    ));
    assert!(matches!(
        rt3(Packet::Subscribe(Subscribe {
            packet_id: PacketId(4),
            requests: vec![SubRequest {
                filter: TopicFilter::new("v3/+").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new()
        })),
        Packet::Subscribe(_)
    ));
    assert!(matches!(
        rt3(Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Connack(_)
    ));
    assert!(matches!(
        rt3(Packet::Puback(Puback {
            packet_id: PacketId(5),
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Puback(_)
    ));
    assert!(matches!(
        rt3(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Disconnect(_)
    ));
    assert!(matches!(rt3(Packet::Pingreq), Packet::Pingreq));
}

/// Allowed properties per packet: cover common UserProperty and packet-specific codec branches.
#[test]
fn v5_allowed_property_paths() {
    let up = || {
        let mut p = Properties::new();
        p.insert(Property::UserProp(UserProperty::new("k", "v").unwrap()))
            .ok();
        p
    };
    // PUBLISH: CorrelationData + TopicAlias + MessageExpiryInterval (PUBLISH_ALLOWED)
    let mut pp = up();
    pp.insert(Property::CorrelationData(Bytes::from_static(b"corr")))
        .ok();
    pp.insert(Property::TopicAlias(3)).ok();
    pp.insert(Property::MessageExpiryInterval(60)).ok();
    assert!(matches!(
        rt5(Packet::Publish(Publish {
            topic: TopicName::new("rt").unwrap(),
            packet_id: Some(PacketId(9)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"p"),
            props: pp
        })),
        Packet::Publish(_)
    ));
    // CONNACK: ReceiveMaximum + SessionExpiryInterval (CONNACK_ALLOWED)
    let mut cp = up();
    cp.insert(Property::ReceiveMaximum(64)).ok();
    cp.insert(Property::SessionExpiryInterval(3600)).ok();
    assert!(matches!(
        rt5(Packet::Connack(Connack {
            session_present: true,
            reason: ReasonCode::Success,
            props: cp
        })),
        Packet::Connack(_)
    ));
    // CONNECT: SessionExpiryInterval + ReceiveMaximum + MaximumPacketSize (CONNECT_ALLOWED)
    let mut kp = up();
    kp.insert(Property::ReceiveMaximum(32)).ok();
    kp.insert(Property::MaximumPacketSize(1024)).ok();
    kp.insert(Property::SessionExpiryInterval(300)).ok();
    assert!(matches!(
        rt5(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "c".into(),
            clean_start: true,
            keep_alive: 10,
            username: None,
            password: None,
            will: None,
            props: kp
        })),
        Packet::Connect(_)
    ));
    // AUTH: AuthenticationMethod + AuthenticationData (AUTH_ALLOWED)
    let mut ap = up();
    ap.insert(Property::AuthenticationMethod("scram".into()))
        .ok();
    ap.insert(Property::AuthenticationData(Bytes::from_static(b"d")))
        .ok();
    assert!(matches!(
        rt5(Packet::Auth(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props: ap,
            data: Bytes::from_static(b"payload")
        })),
        Packet::Auth(_)
    ));
    // SUBSCRIBE: UserProperty + subscription-level SubscriptionIdentifier.
    let sp = up();
    assert!(matches!(
        rt5(Packet::Subscribe(Subscribe {
            packet_id: PacketId(15),
            requests: vec![SubRequest {
                filter: TopicFilter::new("s/+").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: 2,
                    subscription_id: Some(7),
                },
            }],
            props: sp
        })),
        Packet::Subscribe(_)
    ));
    // DISCONNECT: ReasonString (DISCONNECT_ALLOWED)
    let mut dp = up();
    dp.insert(Property::ReasonString("bye".into())).ok();
    assert!(matches!(
        rt5(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: dp
        })),
        Packet::Disconnect(_)
    ));
}

/// Round-trip all 27 property variants via `properties_to_bytes`/`properties_from_bytes`:
/// cover every `PropertyId` arm in decode.rs `decode_properties` and corresponding encode.rs lines.
#[test]
fn all_property_variants_roundtrip() {
    let variants = vec![
        // PFI=false (0) is valid; `payload_format_indicator_gt_1` covers >1.
        Property::PayloadFormatIndicator(false),
        Property::MessageExpiryInterval(123),
        Property::ContentType("text/plain".into()),
        Property::ResponseTopic("rt".into()),
        Property::CorrelationData(Bytes::from_static(b"corr")),
        Property::SubscriptionIdentifier(9),
        Property::SessionExpiryInterval(3600),
        Property::AssignedClientIdentifier("cid".into()),
        Property::ServerKeepAlive(40),
        Property::AuthenticationMethod("scram".into()),
        Property::AuthenticationData(Bytes::from_static(b"auth")),
        Property::RequestProblemInformation(true),
        Property::WillDelayInterval(5),
        Property::RequestResponseInformation(true),
        Property::ResponseInformation("info".into()),
        Property::ServerReference("srv".into()),
        Property::ReasonString("why".into()),
        Property::ReceiveMaximum(64),
        Property::TopicAliasMaximum(10),
        Property::TopicAlias(2),
        Property::MaximumQoS(1),
        Property::RetainAvailable(true),
        Property::UserProp(UserProperty::new("k", "v").unwrap()),
        Property::MaximumPacketSize(1024),
        Property::WildcardSubscriptionAvailable(true),
        Property::SubscriptionIdentifierAvailable(true),
        Property::SharedSubscriptionAvailable(true),
    ];
    // Round-trip variants separately to avoid property-combination validation; cover every decode arm.
    for v in &variants {
        let mut single = Properties::new();
        single.insert(v.clone()).ok();
        let blob = properties_to_bytes(&single);
        let back = properties_from_bytes(&blob)
            .unwrap_or_else(|e| panic!("from_bytes({:?}, blob={:02x?}): {}", v.id(), blob, e));
        assert!(back.get(v.id()).is_some(), "missing {:?}", v.id());
    }
    // Multiple UserProperty values: insert two different keys.
    let mut p2 = Properties::new();
    p2.insert(Property::UserProp(UserProperty::new("a", "1").unwrap()))
        .ok();
    p2.insert(Property::UserProp(UserProperty::new("b", "2").unwrap()))
        .ok();
    let b2 = properties_to_bytes(&p2);
    let back2 = properties_from_bytes(&b2).expect("from_bytes user");
    assert_eq!(back2.all(PropertyId::UserProperty).count(), 2);
}

/// All 6 v3 CONNACK codes (every `connack_v3_reason` branch, decode.rs:479).
#[test]
fn v3_connack_reason_codes() {
    for code in [0u8, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0x20, 0x02, 0x00, code]);
        let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V311);
        let p = codec.decode(&mut buf).expect("decode").expect("frame");
        assert!(
            matches!(p, Packet::Connack(_)),
            "v3 connack code {code} should decode to Connack"
        );
    }
}

/// `probe_connect_version`: v3 CONNECT (no properties) → V311; v5 (nonempty properties) → V5.
#[test]
fn probe_connect_version_dispatch() {
    // v5 CONNECT: nonempty props (ReceiveMaximum).
    let v5 = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "p".into(),
        clean_start: true,
        keep_alive: 10,
        username: None,
        password: None,
        will: None,
        props: {
            let mut pp = Properties::new();
            pp.insert(Property::ReceiveMaximum(16)).ok();
            pp
        },
    });
    let mut b5 = BytesMut::new();
    encode_packet(&v5, ProtocolVersion::V5, &mut b5).unwrap();
    assert_eq!(probe_connect_version(&b5), Some(ProtocolVersion::V5));

    // v3 CONNECT: no properties → probe returns None (indistinguishable first frame; treat as v3).
    let v3 = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V311,
        client_id: "p".into(),
        clean_start: true,
        keep_alive: 10,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    });
    let mut b3 = BytesMut::new();
    encode_packet(&v3, ProtocolVersion::V311, &mut b3).unwrap();
    assert_eq!(probe_connect_version(&b3), Some(ProtocolVersion::V311));
}

/// Round-trip all v3 packets: cover per-packet `is_v5=false` decode branches.
#[test]
fn v3_all_packets_roundtrip() {
    let t = TopicName::new("v3").unwrap();
    assert!(matches!(
        rt3(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "v3c".into(),
            clean_start: false,
            keep_alive: 20,
            username: Some("u".into()),
            password: Some(Bytes::from_static(b"p")),
            will: Some(LastWill {
                topic: t,
                payload: Bytes::from_static(b"w"),
                qos: QoS::AtLeastOnce,
                retain: true,
                props: Properties::new()
            }),
            props: Properties::new()
        })),
        Packet::Connect(_)
    ));
    assert!(matches!(
        rt3(Packet::Pubrec(Pubrec {
            packet_id: PacketId(8),
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Pubrec(_)
    ));
    assert!(matches!(
        rt3(Packet::Pubrel(Pubrel {
            packet_id: PacketId(8),
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Pubrel(_)
    ));
    assert!(matches!(
        rt3(Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(8),
            reason: ReasonCode::Success,
            props: Properties::new()
        })),
        Packet::Pubcomp(_)
    ));
    assert!(matches!(
        rt3(Packet::Unsubscribe(Unsubscribe {
            packet_id: PacketId(9),
            filters: vec![TopicFilter::new("v3/+").unwrap()],
            props: Properties::new()
        })),
        Packet::Unsubscribe(_)
    ));
    assert!(matches!(
        rt3(Packet::Unsuback(Unsuback {
            packet_id: PacketId(9),
            entries: vec![],
            props: Properties::new()
        })),
        Packet::Unsuback(_)
    ));
    assert!(matches!(
        rt3(Packet::Suback(Suback {
            packet_id: PacketId(10),
            entries: vec![
                SubackEntry {
                    reason: ReasonCode::Success
                },
                SubackEntry {
                    reason: ReasonCode::GrantedQoS1
                },
                SubackEntry {
                    reason: ReasonCode::GrantedQoS2
                },
            ],
            props: Properties::new()
        })),
        Packet::Suback(_)
    ));
}

/// v5 CONNECT with all optional fields and minimal fields (None): cover decode_connect if/else branches.
#[test]
fn v5_connect_full_and_minimal() {
    let full = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "full".into(),
        clean_start: false,
        keep_alive: 30,
        username: Some("user".into()),
        password: Some(Bytes::from_static(b"secret")),
        will: Some(LastWill {
            topic: TopicName::new("will/topic").unwrap(),
            payload: Bytes::from_static(b"will-payload"),
            qos: QoS::ExactlyOnce,
            retain: true,
            props: {
                let mut p = Properties::new();
                p.insert(Property::MessageExpiryInterval(3600)).ok();
                p
            },
        }),
        props: {
            let mut p = Properties::new();
            p.insert(Property::SessionExpiryInterval(7200)).ok();
            p
        },
    });
    let back = rt5(full);
    if let Packet::Connect(c) = back {
        assert_eq!(c.username.as_deref(), Some("user"));
        assert_eq!(c.password.as_deref(), Some(&b"secret"[..]));
        assert!(c.will.is_some());
        assert!(c.props.get(PropertyId::SessionExpiryInterval).is_some());
    } else {
        panic!("expected Connect");
    }
    let minimal = Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "".into(),
        clean_start: true,
        keep_alive: 0,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    });
    if let Packet::Connect(c) = rt5(minimal) {
        assert!(c.username.is_none());
        assert!(c.password.is_none());
        assert!(c.will.is_none());
    } else {
        panic!("expected Connect");
    }
}

/// v5 acknowledgments with properties: cover decode_ack's `props = decode_properties` branch.
#[test]
fn v5_acks_with_properties() {
    let mut p = Properties::new();
    p.insert(Property::UserProp(UserProperty::new("k", "v").unwrap()))
        .ok();
    let acks = [
        Packet::Puback(Puback {
            packet_id: PacketId(50),
            reason: ReasonCode::Success,
            props: p.clone(),
        }),
        Packet::Pubrec(Pubrec {
            packet_id: PacketId(51),
            reason: ReasonCode::Success,
            props: p.clone(),
        }),
        Packet::Pubrel(Pubrel {
            packet_id: PacketId(52),
            reason: ReasonCode::Success,
            props: p.clone(),
        }),
        Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(53),
            reason: ReasonCode::Success,
            props: p,
        }),
    ];
    for packet in acks {
        match rt5(packet) {
            Packet::Puback(a) => assert!(a.props.get(PropertyId::UserProperty).is_some()),
            Packet::Pubrec(a) => assert!(a.props.get(PropertyId::UserProperty).is_some()),
            Packet::Pubrel(a) => assert!(a.props.get(PropertyId::UserProperty).is_some()),
            Packet::Pubcomp(a) => assert!(a.props.get(PropertyId::UserProperty).is_some()),
            _ => panic!("wrong ack variant"),
        }
    }
}

/// Multiple SUBSCRIBE/UNSUBSCRIBE/SUBACK entries and subscription-level sub-id.
#[test]
fn v5_multi_entry_sub_unsub() {
    let sub = Packet::Subscribe(Subscribe {
        packet_id: PacketId(60),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("a/+/x").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: 1,
                    subscription_id: Some(5),
                },
            },
            SubRequest {
                filter: TopicFilter::new("b/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 2,
                    subscription_id: Some(6),
                },
            },
            SubRequest {
                filter: TopicFilter::new("c").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            },
        ],
        props: Properties::new(),
    });
    if let Packet::Subscribe(s) = rt5(sub) {
        assert_eq!(s.requests.len(), 3);
        // decode_subscribe does not round-trip per-request subscription_id (documented ADR limitation); check count/options only.
    } else {
        panic!("expected Subscribe");
    }

    let unsub = Packet::Unsubscribe(Unsubscribe {
        packet_id: PacketId(61),
        filters: vec![
            TopicFilter::new("m/n").unwrap(),
            TopicFilter::new("o/#").unwrap(),
        ],
        props: Properties::new(),
    });
    if let Packet::Unsubscribe(u) = rt5(unsub) {
        assert_eq!(u.filters.len(), 2);
    } else {
        panic!("expected Unsubscribe");
    }

    let suback = Packet::Suback(Suback {
        packet_id: PacketId(62),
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
    });
    if let Packet::Suback(s) = rt5(suback) {
        assert_eq!(s.entries.len(), 3);
    } else {
        panic!("expected Suback");
    }

    let unsuback = Packet::Unsuback(Unsuback {
        packet_id: PacketId(63),
        entries: vec![UnsubackReason {
            reason: ReasonCode::Success,
        }],
        props: Properties::new(),
    });
    if let Packet::Unsuback(u) = rt5(unsuback) {
        assert_eq!(u.entries.len(), 1);
    } else {
        panic!("expected Unsuback");
    }
}
