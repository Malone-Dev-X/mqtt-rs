//! Per-packet MQTT 5 allowed property sets and value/packet validation.

use crate::error::ProtoError;
use crate::properties::{Properties, Property, PropertyId};

// Per-packet allowed properties: reject unknown or disallowed properties.
const PUBLISH_ALLOWED: &[PropertyId] = &[
    PropertyId::PayloadFormatIndicator,
    PropertyId::MessageExpiryInterval,
    PropertyId::ContentType,
    PropertyId::ResponseTopic,
    PropertyId::CorrelationData,
    PropertyId::SubscriptionIdentifier,
    PropertyId::TopicAlias,
    PropertyId::UserProperty,
];
const PUBACK_ALLOWED: &[PropertyId] = &[PropertyId::ReasonString, PropertyId::UserProperty];
const SUBSCRIBE_ALLOWED: &[PropertyId] =
    &[PropertyId::SubscriptionIdentifier, PropertyId::UserProperty];
const SUBACK_ALLOWED: &[PropertyId] = &[PropertyId::ReasonString, PropertyId::UserProperty];
const UNSUBSCRIBE_ALLOWED: &[PropertyId] = &[PropertyId::UserProperty];
const UNSUBACK_ALLOWED: &[PropertyId] = &[PropertyId::ReasonString, PropertyId::UserProperty];
const DISCONNECT_ALLOWED: &[PropertyId] = &[
    PropertyId::ReasonString,
    PropertyId::SessionExpiryInterval,
    PropertyId::ServerReference,
    PropertyId::UserProperty,
];
const AUTH_ALLOWED: &[PropertyId] = &[
    PropertyId::AuthenticationMethod,
    PropertyId::AuthenticationData,
    PropertyId::ReasonString,
    PropertyId::UserProperty,
];
const CONNACK_ALLOWED: &[PropertyId] = &[
    PropertyId::SessionExpiryInterval,
    PropertyId::AssignedClientIdentifier,
    PropertyId::ServerKeepAlive,
    PropertyId::ReceiveMaximum,
    PropertyId::AuthenticationMethod,
    PropertyId::AuthenticationData,
    PropertyId::MaximumQoS,
    PropertyId::RetainAvailable,
    PropertyId::MaximumPacketSize,
    PropertyId::TopicAliasMaximum,
    PropertyId::ResponseInformation,
    PropertyId::WildcardSubscriptionAvailable,
    PropertyId::SubscriptionIdentifierAvailable,
    PropertyId::SharedSubscriptionAvailable,
    PropertyId::ServerReference,
    PropertyId::ReasonString,
    PropertyId::UserProperty,
];
const CONNECT_ALLOWED: &[PropertyId] = &[
    PropertyId::SessionExpiryInterval,
    PropertyId::ReceiveMaximum,
    PropertyId::TopicAliasMaximum,
    PropertyId::RequestResponseInformation,
    PropertyId::RequestProblemInformation,
    PropertyId::MaximumPacketSize,
    PropertyId::AuthenticationMethod,
    PropertyId::AuthenticationData,
    PropertyId::UserProperty,
];
const WILL_ALLOWED: &[PropertyId] = &[
    PropertyId::WillDelayInterval,
    PropertyId::PayloadFormatIndicator,
    PropertyId::MessageExpiryInterval,
    PropertyId::ContentType,
    PropertyId::ResponseTopic,
    PropertyId::CorrelationData,
    PropertyId::UserProperty,
];

/// Validate context-free MQTT 5 property values, including numeric/boolean
/// ranges and Response Topic wildcard rejection.
///
/// Packet-specific allowed sets are checked by [`validate_packet_properties`];
/// these rules hold wherever the property appears.
pub fn validate_property_values(props: &Properties) -> Result<(), ProtoError> {
    for prop in props.iter() {
        let id = match prop {
            Property::MaximumQoS(v) if *v > 1 => PropertyId::MaximumQoS,
            Property::ReceiveMaximum(0) => PropertyId::ReceiveMaximum,
            Property::MaximumPacketSize(0) => PropertyId::MaximumPacketSize,
            Property::TopicAlias(0) => PropertyId::TopicAlias,
            Property::SubscriptionIdentifier(0) => PropertyId::SubscriptionIdentifier,
            Property::ResponseTopic(topic) if topic.contains('+') || topic.contains('#') => {
                PropertyId::ResponseTopic
            }
            _ => continue,
        };
        return Err(ProtoError::MalformedProperty(id));
    }
    Ok(())
}

/// Validate all properties against the packet's allowed set (v5); otherwise `PropertyNotAllowed`.
/// v3 property sets are empty, so validation is a no-op.
pub fn validate_packet_properties(packet: &crate::packet::Packet) -> Result<(), ProtoError> {
    let check = |props: &Properties, allowed: &[PropertyId]| -> Result<(), ProtoError> {
        for prop in props.iter() {
            if !allowed.contains(&prop.id()) {
                return Err(ProtoError::PropertyNotAllowed(prop.id()));
            }
        }
        validate_property_values(props)
    };
    match packet {
        crate::packet::Packet::Publish(p) => check(&p.props, PUBLISH_ALLOWED),
        crate::packet::Packet::Puback(p) => check(&p.props, PUBACK_ALLOWED),
        crate::packet::Packet::Pubrec(p) => check(&p.props, PUBACK_ALLOWED),
        crate::packet::Packet::Pubrel(p) => check(&p.props, PUBACK_ALLOWED),
        crate::packet::Packet::Pubcomp(p) => check(&p.props, PUBACK_ALLOWED),
        crate::packet::Packet::Subscribe(p) => {
            if p.props.all(PropertyId::SubscriptionIdentifier).count() > 1 {
                return Err(ProtoError::DuplicateProperty(
                    PropertyId::SubscriptionIdentifier,
                ));
            }
            check(&p.props, SUBSCRIBE_ALLOWED)
        }
        crate::packet::Packet::Suback(p) => check(&p.props, SUBACK_ALLOWED),
        crate::packet::Packet::Unsubscribe(p) => check(&p.props, UNSUBSCRIBE_ALLOWED),
        crate::packet::Packet::Unsuback(p) => check(&p.props, UNSUBACK_ALLOWED),
        crate::packet::Packet::Disconnect(p) => check(&p.props, DISCONNECT_ALLOWED),
        crate::packet::Packet::Auth(p) => check(&p.props, AUTH_ALLOWED),
        crate::packet::Packet::Connack(p) => check(&p.props, CONNACK_ALLOWED),
        crate::packet::Packet::Connect(p) => {
            check(&p.props, CONNECT_ALLOWED)?;
            if let Some(will) = &p.will {
                check(&will.props, WILL_ALLOWED)?;
            }
            Ok(())
        }
        crate::packet::Packet::Pingreq | crate::packet::Packet::Pingresp => Ok(()),
    }
}
