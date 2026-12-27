//! MQTT 5 property-section encoding, shared by every packet body.

use bytes::BytesMut;
use mqtt_proto::properties::{Properties, Property};

use super::wire::{WireSink, encode_binary_bounded, encode_utf8_bounded, encode_varint};

/// Stable Properties serialization (variable length prefix + body) for storage round-trips (ADR-0012).
///
/// Infallible: [`Properties::insert`] rejects values that cannot be represented
/// on the wire.
pub fn properties_to_bytes(props: &Properties) -> Vec<u8> {
    let mut buf = BytesMut::new();
    encode_properties(props, &mut buf);
    buf.freeze().to_vec()
}

pub(crate) fn encode_properties<S: WireSink>(props: &Properties, body: &mut S) {
    let payload_len = props.iter().map(encoded_property_len).sum::<usize>();
    encode_varint(body, payload_len as u32);
    for p in props.iter() {
        encode_property(p, body);
    }
}

fn encoded_property_len(p: &Property) -> usize {
    1 + match p {
        Property::PayloadFormatIndicator(_)
        | Property::RequestProblemInformation(_)
        | Property::RequestResponseInformation(_)
        | Property::MaximumQoS(_)
        | Property::RetainAvailable(_)
        | Property::SubscriptionIdentifierAvailable(_)
        | Property::SharedSubscriptionAvailable(_)
        | Property::WildcardSubscriptionAvailable(_) => 1,
        Property::TopicAlias(_)
        | Property::ReceiveMaximum(_)
        | Property::TopicAliasMaximum(_)
        | Property::ServerKeepAlive(_) => 2,
        Property::MessageExpiryInterval(_)
        | Property::SessionExpiryInterval(_)
        | Property::WillDelayInterval(_)
        | Property::MaximumPacketSize(_) => 4,
        Property::SubscriptionIdentifier(value) => varint_len(*value),
        Property::ContentType(s)
        | Property::ResponseTopic(s)
        | Property::AssignedClientIdentifier(s)
        | Property::ServerReference(s)
        | Property::ReasonString(s)
        | Property::AuthenticationMethod(s)
        | Property::ResponseInformation(s) => 2 + s.len(),
        Property::CorrelationData(b) | Property::AuthenticationData(b) => 2 + b.len(),
        Property::UserProp(up) => 2 + up.key.len() + 2 + up.value.len(),
        _ => 1,
    }
}

fn varint_len(mut value: u32) -> usize {
    let mut len = 1;
    while value >= 128 {
        value /= 128;
        len += 1;
    }
    len
}

fn encode_property<S: WireSink>(p: &Property, buf: &mut S) {
    buf.put_u8(p.id() as u8);
    match p {
        Property::PayloadFormatIndicator(v) => buf.put_u8(u8::from(*v)),
        Property::RequestProblemInformation(v) => buf.put_u8(u8::from(*v)),
        Property::RequestResponseInformation(v) => buf.put_u8(u8::from(*v)),
        Property::MaximumQoS(v) => buf.put_u8(*v),
        Property::MessageExpiryInterval(v) => buf.put_u32(*v),
        Property::SessionExpiryInterval(v) => buf.put_u32(*v),
        Property::WillDelayInterval(v) => buf.put_u32(*v),
        Property::MaximumPacketSize(v) => buf.put_u32(*v),
        Property::TopicAlias(v) => buf.put_u16(*v),
        Property::ReceiveMaximum(v) => buf.put_u16(*v),
        Property::TopicAliasMaximum(v) => buf.put_u16(*v),
        Property::ServerKeepAlive(v) => buf.put_u16(*v),
        Property::RetainAvailable(v) => buf.put_u8(u8::from(*v)),
        Property::SubscriptionIdentifierAvailable(v) => buf.put_u8(u8::from(*v)),
        Property::SharedSubscriptionAvailable(v) => buf.put_u8(u8::from(*v)),
        Property::WildcardSubscriptionAvailable(v) => buf.put_u8(u8::from(*v)),
        Property::SubscriptionIdentifier(v) => encode_varint(buf, *v),
        Property::ContentType(s)
        | Property::ResponseTopic(s)
        | Property::AssignedClientIdentifier(s)
        | Property::ServerReference(s)
        | Property::ReasonString(s)
        | Property::AuthenticationMethod(s)
        | Property::ResponseInformation(s) => encode_utf8_bounded(buf, s),
        Property::CorrelationData(b) | Property::AuthenticationData(b) => {
            encode_binary_bounded(buf, b);
        }
        Property::UserProp(up) => {
            encode_utf8_bounded(buf, &up.key);
            encode_utf8_bounded(buf, &up.value);
        }
        _ => {}
    }
}
