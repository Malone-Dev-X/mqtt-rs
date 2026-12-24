use crate::{
    Message, PacketId, PacketKind, Properties, Property, ProtoError, Publish, QoS, ReasonCode,
    ServerCapabilities, SubscribeOptions, TopicFilter, TopicName, UserProperty,
};
use bytes::Bytes;

#[test]
fn absent_capabilities_allow_all_optional_features() -> Result<(), ProtoError> {
    let mut props = Properties::new();
    props.insert(Property::ServerKeepAlive(60))?;
    let caps = ServerCapabilities::from_connack(&props);
    assert_eq!(caps, ServerCapabilities::default());
    assert_eq!(caps.validate_publish(QoS::ExactlyOnce, true), Ok(()));
    let mut options = SubscribeOptions::new(QoS::ExactlyOnce);
    options.subscription_id = Some(1);
    let filter = TopicFilter::new("$share/group/sensors/+/#")?;
    assert_eq!(caps.validate_subscribe(&filter, &options), Ok(()));
    Ok(())
}

#[test]
fn publish_limits_do_not_reduce_requested_subscription_qos() -> Result<(), ProtoError> {
    for (level, allowed, rejected) in [
        (0, QoS::AtMostOnce, QoS::AtLeastOnce),
        (1, QoS::AtLeastOnce, QoS::ExactlyOnce),
    ] {
        let mut props = Properties::new();
        props.insert(Property::MaximumQoS(level))?;
        props.insert(Property::RetainAvailable(false))?;
        let caps = ServerCapabilities::from_connack(&props);
        assert_eq!(caps.validate_publish(allowed, false), Ok(()));
        assert_eq!(
            caps.validate_publish(rejected, false),
            Err(ReasonCode::QoSNotSupported)
        );
        assert_eq!(
            caps.validate_publish(allowed, true),
            Err(ReasonCode::RetainNotSupported)
        );
        let options = SubscribeOptions::new(QoS::ExactlyOnce);
        assert_eq!(
            caps.validate_subscribe(&TopicFilter::new("a")?, &options),
            Ok(())
        );
    }
    Ok(())
}

#[test]
fn unavailable_subscription_features_report_specific_reasons() -> Result<(), ProtoError> {
    let mut props = Properties::new();
    props.insert(Property::SharedSubscriptionAvailable(false))?;
    props.insert(Property::WildcardSubscriptionAvailable(false))?;
    props.insert(Property::SubscriptionIdentifierAvailable(false))?;
    let caps = ServerCapabilities::from_connack(&props);
    let mut options = SubscribeOptions::new(QoS::AtLeastOnce);
    let exact = TopicFilter::new("sensors/temp")?;
    assert_eq!(caps.validate_subscribe(&exact, &options), Ok(()));
    assert_eq!(
        caps.validate_subscribe(&TopicFilter::new("$share/group/sensors/temp")?, &options),
        Err(ReasonCode::SharedSubscriptionsNotSupported)
    );
    for filter in ["sensors/+", "sensors/#"] {
        assert_eq!(
            caps.validate_subscribe(&TopicFilter::new(filter)?, &options),
            Err(ReasonCode::WildcardSubscriptionsNotSupported)
        );
    }
    options.subscription_id = Some(1);
    assert_eq!(
        caps.validate_subscribe(&exact, &options),
        Err(ReasonCode::SubscriptionIdsNotSupported)
    );
    Ok(())
}

#[test]
fn retransmission_and_application_message_share_the_same_byte_budget() -> Result<(), ProtoError> {
    let topic = TopicName::new("温度")?;
    let payload = Bytes::from_static(b"42");
    let mut props = Properties::new();
    props.insert(Property::ContentType("text/plain".into()))?;
    props.insert(Property::CorrelationData(Bytes::from_static(b"\0\xff")))?;
    props.insert(Property::UserProp(UserProperty::new("区", "北")?))?;
    props.insert(Property::MessageExpiryInterval(30))?;
    let message =
        Message::new(topic.clone(), payload.clone(), QoS::AtLeastOnce).properties(props.clone());
    let packet = Publish::new(topic, payload, QoS::AtLeastOnce)
        .props(props)
        .packet_id(Some(PacketId(42)))
        .dup(true);
    // UTF-8 topic and payload occupy 8 bytes, dynamic property values another 18.
    let expected = size_of::<Message>() + 8 + 4 * size_of::<Property>() + 18;
    assert_eq!(message.buffered_size(), expected);
    assert_eq!(packet.buffered_size(), expected);
    Ok(())
}

#[test]
fn fixed_header_type_nibbles_follow_mqtt_wire_order() {
    use PacketKind::*;
    let kinds = [
        Connect,
        Connack,
        Publish,
        Puback,
        Pubrec,
        Pubrel,
        Pubcomp,
        Subscribe,
        Suback,
        Unsubscribe,
        Unsuback,
        Pingreq,
        Pingresp,
        Disconnect,
        Auth,
    ];
    for (code, kind) in (1u8..=15).zip(kinds) {
        assert_eq!(PacketKind::from_u8(code), Some(kind));
        assert_eq!(u8::from(kind), code);
    }
    assert_eq!(PacketKind::from_u8(0), None);
    assert_eq!(PacketKind::from_u8(16), None);
}
