#![allow(clippy::unwrap_used, clippy::panic)]
use crate::packet::{Connect, LastWill, Packet, Publish, Pubrel, Subscribe, Unsubscribe};
use crate::properties::{Properties, Property, UserProperty};
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::{TopicFilter, TopicName};
use crate::{PacketKind, ProtocolVersion};

mod contracts;

// ---- ProtocolVersion negotiation ----
#[test]
fn version_negotiation() {
    assert_eq!(
        ProtocolVersion::from_name_and_level("MQIsdp", 3).ok(),
        Some(ProtocolVersion::V31)
    );
    assert_eq!(
        ProtocolVersion::from_name_and_level("MQTT", 4).ok(),
        Some(ProtocolVersion::V311)
    );
    assert_eq!(
        ProtocolVersion::from_name_and_level("MQTT", 5).ok(),
        Some(ProtocolVersion::V5)
    );
    // Still reject invalid protocol names/levels.
    assert!(ProtocolVersion::from_name_and_level("MQTT", 3).is_err());
    assert!(ProtocolVersion::from_name_and_level("MQIsdp", 4).is_err());
}

// ---- TopicName (no wildcards, $ prefix, empty topics) ----
#[test]
fn topic_name_rejects_wildcards() {
    assert!(TopicName::new("a/+/b").is_err());
    assert!(TopicName::new("a/#").is_err());
    assert!(TopicName::new("sensors/temp").is_ok());
    assert!(TopicName::new("").is_err());
    // Reject U+0000.
    assert!(TopicName::new("a\u{0000}b").is_err());
}

#[test]
fn topic_name_system_prefix() {
    let t = TopicName::new("$SYS/broker/connections").unwrap();
    assert!(t.is_system());
    let t2 = TopicName::new("sensors/1").unwrap();
    assert!(!t2.is_system());
}

// ---- TopicFilter (#/+ rules, a/# matches a, $ isolation) ----
#[test]
fn topic_filter_hash_position() {
    assert!(TopicFilter::new("a/#").is_ok());
    assert!(TopicFilter::new("#").is_ok());
    assert!(TopicFilter::new("a/#/b").is_err());
    assert!(TopicFilter::new("a/b#").is_err());
    assert!(TopicFilter::new("a/+/+").is_ok());
    // '+' occupies an entire level.
    assert!(TopicFilter::new("a+b").is_err());
}

#[test]
fn topic_filter_matches_hash_parent() {
    let f = TopicFilter::new("a/#").unwrap();
    assert!(f.matches(&TopicName::new("a").unwrap()));
    assert!(f.matches(&TopicName::new("a/b").unwrap()));
    assert!(f.matches(&TopicName::new("a/b/c").unwrap()));
    assert!(!f.matches(&TopicName::new("b").unwrap()));
}

#[test]
fn topic_filter_plus_matches_single_layer() {
    let f = TopicFilter::new("sensors/+/temp").unwrap();
    assert!(f.matches(&TopicName::new("sensors/1/temp").unwrap()));
    assert!(f.matches(&TopicName::new("sensors//temp").unwrap())); // Contains an empty level.
    assert!(!f.matches(&TopicName::new("sensors/1/2/temp").unwrap()));
}

#[test]
fn topic_filter_system_isolation() {
    // First-level wildcards do not match $ topics.
    let f = TopicFilter::new("#").unwrap();
    assert!(!f.matches(&TopicName::new("$SYS/x").unwrap()));
    let f2 = TopicFilter::new("+/temp").unwrap();
    assert!(!f2.matches(&TopicName::new("$SYS/temp").unwrap()));
    // Explicit $ filters match.
    let f3 = TopicFilter::new("$SYS/#").unwrap();
    assert!(f3.matches(&TopicName::new("$SYS/temp").unwrap()));
    assert!(f3.matches(&TopicName::new("$SYS/a/b").unwrap()));
}

#[test]
fn topic_filter_exact() {
    let f = TopicFilter::new("a/b/c").unwrap();
    assert!(f.matches(&TopicName::new("a/b/c").unwrap()));
    assert!(!f.matches(&TopicName::new("a/b").unwrap()));
}

// ---- QoS (QoS3 malformed; delivery QoS=min) ----
#[test]
fn qos_bits() {
    assert_eq!(QoS::from_bits(0).ok(), Some(QoS::AtMostOnce));
    assert_eq!(QoS::from_bits(1).ok(), Some(QoS::AtLeastOnce));
    assert_eq!(QoS::from_bits(2).ok(), Some(QoS::ExactlyOnce));
    assert!(QoS::from_bits(3).is_err());
    assert_eq!(QoS::ExactlyOnce.min(QoS::AtLeastOnce), QoS::AtLeastOnce);
    assert_eq!(QoS::AtMostOnce.min(QoS::ExactlyOnce), QoS::AtMostOnce);
}

// ---- Allowed Reason Code sets ----
#[test]
fn reason_code_allowed_sets() {
    // Regression: 0x00 must map to Success rather than the generic 0x80 failure code.
    assert_eq!(ReasonCode::from_u8(0x00), Ok(ReasonCode::Success));
    assert!(ReasonCode::Success.validate_for(PacketKind::Puback).is_ok());
    assert!(
        ReasonCode::NoMatchingSubscribers
            .validate_for(PacketKind::Puback)
            .is_ok()
    );
    // Pubrel allows only 0x00 / 0x92.
    assert!(
        ReasonCode::PacketIdNotFound
            .validate_for(PacketKind::Pubrel)
            .is_ok()
    );
    assert!(
        ReasonCode::NoMatchingSubscribers
            .validate_for(PacketKind::Pubrel)
            .is_err()
    );
    // Auth allows only 0x00/0x18/0x19.
    assert!(
        ReasonCode::ContinueAuthentication
            .validate_for(PacketKind::Auth)
            .is_ok()
    );
    assert!(ReasonCode::Success.validate_for(PacketKind::Auth).is_ok());
}

// ---- Properties duplicate rules ----
#[test]
fn properties_duplicate_rejected() {
    let mut p = Properties::new();
    assert!(p.insert(Property::ReceiveMaximum(10)).is_ok());
    assert!(p.insert(Property::ReceiveMaximum(20)).is_err());
    // User Property allows multiple values.
    assert!(
        p.insert(Property::UserProp(UserProperty::new("k", "v1").unwrap()))
            .is_ok()
    );
    assert!(
        p.insert(Property::UserProp(UserProperty::new("k", "v2").unwrap()))
            .is_ok()
    );
    assert_eq!(
        p.all(crate::properties::PropertyId::UserProperty).count(),
        2
    );
}

// ---- PacketKind fixed-header flags (PUBREL/SUBSCRIBE/UNSUBSCRIBE=0010) ----
#[test]
fn required_flags() {
    assert_eq!(PacketKind::Pubrel.required_flags(), 0b0010);
    assert_eq!(PacketKind::Subscribe.required_flags(), 0b0010);
    assert_eq!(PacketKind::Unsubscribe.required_flags(), 0b0010);
    assert_eq!(PacketKind::Publish.required_flags(), 0);
    assert_eq!(PacketKind::Connect.required_flags(), 0);
}

// ---- Nonzero PacketId ----
#[test]
fn packet_id_nonzero() {
    assert!(crate::packet::PacketId::new(0).is_err());
    assert_eq!(crate::packet::PacketId::new(1).unwrap().get(), 1);
    assert_eq!(crate::packet::PacketId::new(65535).unwrap().get(), 65535);
}

// ---- Packet:kind dispatch and construction smoke tests (unified model) ----
#[test]
fn packet_kind_dispatch() {
    let c = Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "cli".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: Some(LastWill {
            topic: TopicName::new("w/t").unwrap(),
            payload: bytes::Bytes::from_static(b"bye"),
            qos: QoS::AtLeastOnce,
            retain: false,
            props: Properties::new(),
        }),
        props: Properties::new(),
    };
    let p = Packet::Connect(c);
    assert_eq!(p.kind(), PacketKind::Connect);

    let pubrel = Packet::Pubrel(Pubrel {
        packet_id: crate::packet::PacketId::new(7).unwrap(),
        reason: ReasonCode::Success,
        props: Properties::new(),
    });
    assert_eq!(pubrel.kind(), PacketKind::Pubrel);

    let sub = Packet::Subscribe(Subscribe {
        packet_id: crate::packet::PacketId::new(8).unwrap(),
        requests: vec![crate::packet::SubRequest {
            filter: TopicFilter::new("a/+").unwrap(),
            options: crate::packet::SubscribeOptions {
                qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    });
    assert_eq!(sub.kind(), PacketKind::Subscribe);

    let unsub = Packet::Unsubscribe(Unsubscribe {
        packet_id: crate::packet::PacketId::new(9).unwrap(),
        filters: vec![TopicFilter::new("a/#").unwrap()],
        props: Properties::new(),
    });
    assert_eq!(unsub.kind(), PacketKind::Unsubscribe);

    let pubmsg = Packet::Publish(Publish {
        topic: TopicName::new("a/b").unwrap(),
        packet_id: Some(crate::packet::PacketId::new(1).unwrap()),
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: bytes::Bytes::from_static(b"x"),
        props: Properties::new(),
    });
    assert_eq!(pubmsg.kind(), PacketKind::Publish);
    if let Packet::Publish(pubm) = &pubmsg {
        assert_eq!(pubm.payload_bytes(), b"x");
    } else {
        panic!("expected Publish variant");
    }
}
