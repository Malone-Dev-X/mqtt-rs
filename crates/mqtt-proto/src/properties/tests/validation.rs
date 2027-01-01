use super::*;

#[test]
fn validate_packet_properties_allowed_and_rejected() {
    // Allowed set: Ok.
    let mut p = Properties::new();
    p.insert(Property::PayloadFormatIndicator(true)).unwrap();
    let pubpkt = Packet::Publish(crate::packet::Publish {
        topic: crate::topic::TopicName::new("t").unwrap(),
        packet_id: Some(crate::packet::PacketId::new(1).unwrap()),
        qos: crate::qos::QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: bytes::Bytes::new(),
        props: p,
    });
    assert!(validate_packet_properties(&pubpkt).is_ok());

    // PUBLISH disallows ReceiveMaximum: reject.
    let mut bad = Properties::new();
    bad.insert(Property::ReceiveMaximum(1)).unwrap();
    let badpub = Packet::Publish(crate::packet::Publish {
        topic: crate::topic::TopicName::new("t").unwrap(),
        packet_id: Some(crate::packet::PacketId::new(1).unwrap()),
        qos: crate::qos::QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: bytes::Bytes::new(),
        props: bad,
    });
    assert!(matches!(
        validate_packet_properties(&badpub),
        Err(ProtoError::PropertyNotAllowed(PropertyId::ReceiveMaximum))
    ));

    // Empty property sets for other packets: Ok (exercise every match arm).
    let empty_props = Properties::new();
    let pid = crate::packet::PacketId::new(1).unwrap();
    for pkt in [
        Packet::Puback(crate::packet::Puback {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: empty_props.clone(),
        }),
        Packet::Pubrec(crate::packet::Pubrec {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: empty_props.clone(),
        }),
        Packet::Pubcomp(crate::packet::Pubcomp {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: empty_props.clone(),
        }),
        Packet::Suback(crate::packet::Suback {
            packet_id: pid,
            entries: vec![],
            props: empty_props.clone(),
        }),
        Packet::Unsuback(crate::packet::Unsuback {
            packet_id: pid,
            entries: vec![],
            props: empty_props.clone(),
        }),
        Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: empty_props.clone(),
        }),
        Packet::Auth(Auth {
            reason: ReasonCode::Success,
            props: empty_props.clone(),
            data: bytes::Bytes::new(),
        }),
        Packet::Connack(Connack {
            session_present: true,
            reason: ReasonCode::Success,
            props: empty_props.clone(),
        }),
        Packet::Pingreq,
        Packet::Pingresp,
    ] {
        assert!(validate_packet_properties(&pkt).is_ok());
    }
}

#[test]
fn property_value_ranges_are_validated() {
    let invalid = [
        (Property::MaximumQoS(2), PropertyId::MaximumQoS),
        (Property::ReceiveMaximum(0), PropertyId::ReceiveMaximum),
        (
            Property::MaximumPacketSize(0),
            PropertyId::MaximumPacketSize,
        ),
        (Property::TopicAlias(0), PropertyId::TopicAlias),
        (
            Property::SubscriptionIdentifier(0),
            PropertyId::SubscriptionIdentifier,
        ),
        (
            Property::ResponseTopic("bad/#".into()),
            PropertyId::ResponseTopic,
        ),
        (
            Property::ResponseTopic("bad/+".into()),
            PropertyId::ResponseTopic,
        ),
    ];
    for (property, id) in invalid {
        let mut props = Properties::new();
        props.insert(property).unwrap();
        assert_eq!(
            validate_property_values(&props),
            Err(ProtoError::MalformedProperty(id))
        );
    }

    let mut valid = Properties::new();
    valid.insert(Property::MaximumQoS(1)).unwrap();
    valid.insert(Property::ReceiveMaximum(1)).unwrap();
    valid.insert(Property::MaximumPacketSize(1)).unwrap();
    valid.insert(Property::TopicAlias(1)).unwrap();
    valid.insert(Property::SubscriptionIdentifier(1)).unwrap();
    valid
        .insert(Property::ResponseTopic("response/topic".into()))
        .unwrap();
    assert!(validate_property_values(&valid).is_ok());
}
