#![allow(clippy::unwrap_used, clippy::panic)]
use super::*;
use crate::error::ProtoError;
use crate::properties::Properties;
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::{TopicFilter, TopicName};

fn pid(n: u16) -> PacketId {
    PacketId::new(n).unwrap()
}

fn empty_topic() -> TopicName {
    TopicName::new("t").unwrap()
}

/// Construct all 15 `Packet` variants to cover every `Packet::kind()` match arm.
fn all_variants() -> Vec<Packet> {
    let props = Properties::new();
    vec![
        Packet::Connect(Connect {
            protocol_version: crate::ProtocolVersion::V5,
            client_id: "c".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            props: props.clone(),
        }),
        Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Publish(Publish {
            topic: empty_topic(),
            packet_id: Some(pid(1)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"x"),
            props: props.clone(),
        }),
        Packet::Puback(Puback {
            packet_id: pid(1),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Pubrec(Pubrec {
            packet_id: pid(1),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Pubrel(Pubrel {
            packet_id: pid(1),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Pubcomp(Pubcomp {
            packet_id: pid(1),
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Subscribe(Subscribe {
            packet_id: pid(2),
            requests: vec![SubRequest {
                filter: TopicFilter::new("a/+").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: Some(1),
                },
            }],
            props: props.clone(),
        }),
        Packet::Suback(Suback {
            packet_id: pid(2),
            entries: vec![SubackEntry {
                reason: ReasonCode::GrantedQoS1,
            }],
            props: props.clone(),
        }),
        Packet::Unsubscribe(Unsubscribe {
            packet_id: pid(3),
            filters: vec![TopicFilter::new("a/#").unwrap()],
            props: props.clone(),
        }),
        Packet::Unsuback(Unsuback {
            packet_id: pid(3),
            entries: vec![UnsubackReason {
                reason: ReasonCode::NoSubscriptionExisted,
            }],
            props: props.clone(),
        }),
        Packet::Pingreq,
        Packet::Pingresp,
        Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: props.clone(),
        }),
        Packet::Auth(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props,
            data: bytes::Bytes::new(),
        }),
    ]
}

#[test]
fn packet_kind_all_variants() {
    let expected = [
        crate::PacketKind::Connect,
        crate::PacketKind::Connack,
        crate::PacketKind::Publish,
        crate::PacketKind::Puback,
        crate::PacketKind::Pubrec,
        crate::PacketKind::Pubrel,
        crate::PacketKind::Pubcomp,
        crate::PacketKind::Subscribe,
        crate::PacketKind::Suback,
        crate::PacketKind::Unsubscribe,
        crate::PacketKind::Unsuback,
        crate::PacketKind::Pingreq,
        crate::PacketKind::Pingresp,
        crate::PacketKind::Disconnect,
        crate::PacketKind::Auth,
    ];
    let v = all_variants();
    assert_eq!(v.len(), expected.len());
    for (p, e) in v.iter().zip(expected) {
        assert_eq!(p.kind(), e);
    }
}

mod construction;
/// Cover all builders (LastWill / Connect / Publish / SubscribeOptions / Message / SubRequest).
/// Exercise these SSOT chains shared by codec/session/broker to complete packet.rs line coverage.
mod length;
mod validation;
