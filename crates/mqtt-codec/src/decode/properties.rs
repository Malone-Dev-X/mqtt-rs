//! MQTT 5 property-section decoding, shared by every packet body.

use bytes::Bytes;

use mqtt_proto::ProtoError;
use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::properties::{
    Properties, Property, PropertyId, UserProperty, validate_property_values,
};

use super::reader::Reader;
use crate::error::CodecError;

/// Deserialize Properties from `properties_to_bytes` output (storage round-trip, ADR-0012).
pub fn properties_from_bytes(bytes: &[u8]) -> Result<Properties, CodecError> {
    let mut reader = Reader::new(Bytes::copy_from_slice(bytes));
    decode_properties(&mut reader)
}

/// Decode one length-prefixed property section from the body.
pub(crate) fn decode_properties(r: &mut Reader) -> Result<Properties, CodecError> {
    let len = r.u32_varint()? as usize;
    let mut section = Reader::new(r.take(len)?);
    let mut props = Properties::new();
    while section.remaining() > 0 {
        let id = section.u8()?;
        let pid = PropertyId::from_u8(id).ok_or(CodecError::Proto(ProtoError::Malformed(
            MalformedErrorDetail::UnknownPropertyId,
        )))?;
        let prop = decode_property(&mut section, pid)?;
        props.insert(prop).map_err(CodecError::Proto)?;
    }
    // Context-free value ranges, enforced here so every decoded
    // section (including stored round-trips) shares one check.
    validate_property_values(&props).map_err(CodecError::Proto)?;
    Ok(props)
}

/// Decode one property value by identifier; the identifier byte is already consumed.
fn decode_property(section: &mut Reader, pid: PropertyId) -> Result<Property, CodecError> {
    Ok(match pid {
        PropertyId::PayloadFormatIndicator => {
            // Payload Format Indicator allows only 0/1; >1 is a protocol error.
            match section.u8()? {
                0 => Property::PayloadFormatIndicator(false),
                1 => Property::PayloadFormatIndicator(true),
                _ => {
                    return Err(CodecError::Proto(ProtoError::Malformed(
                        MalformedErrorDetail::PayloadFormatIndicatorOutOfRange,
                    )));
                }
            }
        }
        PropertyId::RequestProblemInformation => {
            Property::RequestProblemInformation(section.boolean(pid)?)
        }
        PropertyId::RequestResponseInformation => {
            Property::RequestResponseInformation(section.boolean(pid)?)
        }
        PropertyId::MaximumQoS => Property::MaximumQoS(section.u8()?),
        PropertyId::MessageExpiryInterval => Property::MessageExpiryInterval(section.u32()?),
        PropertyId::SessionExpiryInterval => Property::SessionExpiryInterval(section.u32()?),
        PropertyId::WillDelayInterval => Property::WillDelayInterval(section.u32()?),
        PropertyId::MaximumPacketSize => Property::MaximumPacketSize(section.u32()?),
        PropertyId::TopicAlias => Property::TopicAlias(section.u16()?),
        PropertyId::ReceiveMaximum => Property::ReceiveMaximum(section.u16()?),
        PropertyId::TopicAliasMaximum => Property::TopicAliasMaximum(section.u16()?),
        PropertyId::ServerKeepAlive => Property::ServerKeepAlive(section.u16()?),
        PropertyId::RetainAvailable => Property::RetainAvailable(section.boolean(pid)?),
        PropertyId::SubscriptionIdentifierAvailable => {
            Property::SubscriptionIdentifierAvailable(section.boolean(pid)?)
        }
        PropertyId::SharedSubscriptionAvailable => {
            Property::SharedSubscriptionAvailable(section.boolean(pid)?)
        }
        PropertyId::WildcardSubscriptionAvailable => {
            Property::WildcardSubscriptionAvailable(section.boolean(pid)?)
        }
        PropertyId::SubscriptionIdentifier => {
            Property::SubscriptionIdentifier(section.u32_varint()?)
        }
        PropertyId::ContentType => Property::ContentType(section.string()?),
        PropertyId::ResponseTopic => Property::ResponseTopic(section.string()?),
        PropertyId::AssignedClientIdentifier => {
            Property::AssignedClientIdentifier(section.string()?)
        }
        PropertyId::ServerReference => Property::ServerReference(section.string()?),
        PropertyId::ReasonString => Property::ReasonString(section.string()?),
        PropertyId::AuthenticationMethod => Property::AuthenticationMethod(section.string()?),
        PropertyId::ResponseInformation => Property::ResponseInformation(section.string()?),
        PropertyId::CorrelationData => Property::CorrelationData(section.binary()?),
        PropertyId::AuthenticationData => Property::AuthenticationData(section.binary()?),
        PropertyId::UserProperty => {
            let key = section.string()?;
            let value = section.string()?;
            Property::UserProp(UserProperty { key, value })
        }
        _ => {
            return Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::UnknownPropertyId,
            )));
        }
    })
}
